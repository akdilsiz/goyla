package test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const proxyAuthHeader = "Proxy-Authorization"

// TestProxyFailClosed starts with a warm direct pool. Invalid routes must never
// reuse that pool, even through the fluent API or a subsequent client copy.
func TestProxyFailClosed(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	c, err := goyla.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	_, _, err = c.Get("/")
	require.NoError(t, err)
	for _, u := range []*url.URL{nil, {}, {Scheme: "http"}, {Scheme: "file", Host: "localhost"}, {Scheme: "http", Host: "localhost:0"}, {Scheme: "http", Host: "localhost:70000"}, {Scheme: "http", Host: "localhost:"}, {Scheme: "http", Host: "localhost", Path: "/other"}, {Scheme: "http", Host: "bad host"}, {Scheme: "http", Host: "localhost", RawQuery: "a=b"}} {
		_, err := goyla.WithProxyOptions(c, goyla.ProxyOptions{URL: u})
		assert.Error(t, err)
		bad := c.Copy().WithProxy(u)
		got, status, err := bad.Copy().Get("/")
		require.Error(t, err)
		assert.Nil(t, got)
		assert.Equal(t, -1, status)
	}
	assert.Equal(t, int32(1), hits.Load())
}

// TestProxyValidation rejects inconsistent options without dialing a real proxy.
func TestProxyValidation(t *testing.T) {
	u := &url.URL{Scheme: "http", Host: "localhost"}
	for _, opts := range []goyla.ProxyOptions{
		{}, {URL: u, FromEnvironment: true}, {URL: u, ConnectTimeout: -1}, {URL: u, DialTimeout: -1},
		{URL: u, TLSConfig: &tls.Config{}}, {URL: &url.URL{Scheme: "https", Host: "localhost"}, TLSConfig: &tls.Config{InsecureSkipVerify: true}},
		{URL: &url.URL{Scheme: "https", Host: "localhost"}, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS12}},
		{URL: u, NoProxy: []string{"localhost:0"}}, {URL: u, NoProxy: []string{"127.0.0.1/99"}},
		{URL: &url.URL{Scheme: "http", Host: "localhost", User: url.User("bad:name")}},
		{URL: &url.URL{Scheme: "socks5", Host: "localhost", User: url.User("missing-password")}},
	} {
		c, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, "http://127.0.0.1", goyla.Options{Proxy: &opts})
		assert.Error(t, err)
		assert.Nil(t, c)
	}
	_, err := goyla.WithoutProxy[book](nil)
	assert.Error(t, err)
	_, err = goyla.WithProxyOptions[book](nil, goyla.ProxyOptions{URL: u})
	assert.Error(t, err)
}

// TestProxySetupCancellation exercises a proxy that accepts TCP but withholds its reply.
func TestProxySetupCancellation(t *testing.T) {
	for _, mode := range []string{"timeout", "cancel", "stream"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if mode != "timeout" {
					cancel()
				}
				<-r.Context().Done()
			}))
			t.Cleanup(srv.Close)
			u, err := url.Parse(srv.URL)
			require.NoError(t, err)
			baseCtx := ctx
			if mode == "stream" {
				baseCtx = t.Context()
			}
			limit := 3 * time.Second
			if mode == "timeout" {
				limit = 150 * time.Millisecond
			}
			c, err := goyla.NewClientWithOptions(baseCtx, testLogger{}, false, "http://127.0.0.1:1", goyla.Options{Proxy: &goyla.ProxyOptions{URL: u, ConnectTimeout: limit}})
			require.NoError(t, err)
			start := time.Now()
			if mode == "stream" {
				err = goyla.StreamJSONL(ctx, c, "/", func(int) error { return errors.New("unexpected data") })
			} else {
				_, _, err = c.Get("/")
			}
			if mode == "timeout" {
				assert.ErrorIs(t, err, context.DeadlineExceeded)
			} else {
				assert.ErrorIs(t, err, context.Canceled)
			}
			assert.Less(t, time.Since(start), 2*time.Second)
			assert.Equal(t, int32(1), calls.Load())
		})
	}
}

// TestProxyStreamRefusal ensures a rejected CONNECT never yields a record
// or retries the stream directly against the target.
func TestProxyStreamRefusal(t *testing.T) {
	var hits, attempts atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(target.Close)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		assert.Equal(t, http.MethodConnect, r.Method)
		assert.Equal(t, target.Listener.Addr().String(), r.Host)
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	t.Cleanup(proxy.Close)
	u, err := url.Parse(proxy.URL)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, target.URL)
	require.NoError(t, err)
	err = goyla.StreamJSONL(ctx, base.WithProxy(u), "/events", func(int) error {
		t.Error("rejected proxy delivered a record")
		return nil
	})
	require.ErrorContains(t, err, "407")
	assert.Positive(t, attempts.Load())
	assert.Zero(t, hits.Load())
	assert.NoError(t, ctx.Err())
}

// TestProxyCredentials checks Basic credentials on CONNECT and redaction on 407.
func TestProxyCredentials(t *testing.T) {
	name, password := rand.Text(), rand.Text()+"@:/"
	auth := base64.StdEncoding.EncodeToString([]byte(name + ":" + password))
	var seen atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.Store(r.Method == http.MethodConnect && r.Header.Get(proxyAuthHeader) == "Basic "+auth)
		http.Error(w, password, http.StatusProxyAuthRequired)
	}))
	t.Cleanup(proxy.Close)
	u, err := url.Parse(proxy.URL)
	require.NoError(t, err)
	u.User = url.UserPassword(name, password)
	logger := &captureLogger{}
	stats := &goyla.ConnStats{}
	c, err := goyla.NewClientWithOptions(t.Context(), logger, false, "http://127.0.0.1:1", goyla.Options{Stats: stats, Proxy: &goyla.ProxyOptions{URL: u}})
	require.NoError(t, err)
	_, _, err = c.Get("/")
	require.Error(t, err)
	assert.True(t, seen.Load())
	assert.Zero(t, stats.ProxyOpened())
	assert.Zero(t, stats.Opened())
	combined := err.Error() + strings.Join(logger.messages, " ")
	if strings.Contains(combined, password) || strings.Contains(combined, name) || strings.Contains(combined, auth) {
		t.Fatal("proxy authentication material leaked")
	}
	assert.ErrorContains(t, err, "407")
}

// TestHTTPSProxyTLS checks the outer certificate independently of origin TLS and pinning.
func TestHTTPSProxyTLS(t *testing.T) {
	var hits, tunnels atomic.Int32
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Empty(t, r.Header.Get(proxyAuthHeader))
		_, _ = io.WriteString(w, `{"success":true}`)
	}))
	t.Cleanup(target.Close)
	proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != target.Listener.Addr().String() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		up, err := net.DialTimeout("tcp", target.Listener.Addr().String(), time.Second)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = up.Close() }()
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		tunnels.Add(1)
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n")
		go func() { _, _ = io.Copy(up, rw.Reader); _ = up.Close() }()
		_, _ = io.Copy(conn, up)
	}))
	t.Cleanup(proxy.Close)
	u, err := url.Parse(proxy.URL)
	require.NoError(t, err)
	stats := &goyla.ConnStats{}
	base, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, target.URL, goyla.Options{Stats: stats})
	require.NoError(t, err)
	base, err = base.WithCertificate(target.Certificate().Raw, false)
	require.NoError(t, err)
	_, _, err = base.Copy().WithProxy(u).Get("/")
	assert.Error(t, err, "trusting the target must not trust the proxy")
	assert.Zero(t, tunnels.Load())
	roots := x509.NewCertPool()
	roots.AddCert(proxy.Certificate())
	cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	proxied, err := goyla.WithProxyOptions(base, goyla.ProxyOptions{URL: u, TLSConfig: cfg})
	require.NoError(t, err)
	assert.Empty(t, cfg.ServerName)
	_, _, err = proxied.Copy().WithFingerprint("wrong").Get("/")
	assert.Error(t, err, "the origin pin must still be checked inside HTTPS proxy TLS")
	assert.Zero(t, hits.Load())
	pin := sha256.Sum256(target.Certificate().Raw)
	resp, status, err := proxied.WithFingerprint(hex.EncodeToString(pin[:])).AddRequestHeader(proxyAuthHeader, "not-for-origin").Get("/")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.True(t, resp.GetSuccess())
	assert.Equal(t, int32(1), hits.Load())
	assert.GreaterOrEqual(t, tunnels.Load(), int32(2))
	assert.Equal(t, int64(tunnels.Load()), stats.ProxyOpened())
	assert.GreaterOrEqual(t, stats.ProxyClosed(), int64(1))
}

// TestProxyRouteCopies verifies explicit bypasses, per-copy routing and restored direct dialing.
func TestProxyRouteCopies(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(target.Close)
	u, tunnels := startConnectProxy(t)
	stats := &goyla.ConnStats{}
	base, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, target.URL, goyla.Options{
		Stats: stats, DialTimeout: time.Second, TCPKeepAlive: time.Second,
	})
	require.NoError(t, err)
	proxied, err := goyla.WithProxyOptions(base, goyla.ProxyOptions{URL: u, TCPKeepAlive: time.Second})
	require.NoError(t, err)
	direct, err := goyla.WithoutProxy(proxied)
	require.NoError(t, err)
	for _, c := range []goyla.Client{proxied, base, direct, proxied.Copy()} {
		_, status, err := c.Get("/")
		require.NoError(t, err)
		assert.Equal(t, http.StatusNoContent, status)
	}
	assert.Equal(t, int32(1), tunnels.Load())
	assert.Equal(t, int64(3), stats.Opened())
	assert.Equal(t, int64(1), stats.ProxyOpened())

	for _, tc := range []struct {
		rule   string
		bypass bool
	}{
		{"127.0.0.0/8", true}, {"127.0.0.1", true}, {target.Listener.Addr().String(), true}, {"*", true},
		{"127.0.0.1:1", false}, {"::1/128", false}, {"invalid.example", false},
	} {
		t.Run(tc.rule, func(t *testing.T) {
			before := tunnels.Load()
			c, err := goyla.WithProxyOptions(base, goyla.ProxyOptions{URL: u, NoProxy: []string{tc.rule}})
			require.NoError(t, err)
			_, status, err := c.Get("/")
			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, status)
			assert.Equal(t, tc.bypass, before == tunnels.Load())
		})
	}
}

// TestProxyEnvironment uses only synthetic environment values and loopback endpoints.
func TestProxyEnvironment(t *testing.T) {
	for _, key := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy", "REQUEST_METHOD"} {
		t.Setenv(key, "")
	}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	t.Cleanup(target.Close)
	proxy, tunnels := startConnectProxy(t)
	opts := goyla.Options{Proxy: &goyla.ProxyOptions{FromEnvironment: true}}
	for _, bad := range []string{"", "http://[invalid"} {
		t.Setenv("HTTP_PROXY", bad)
		_, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, target.URL, opts)
		assert.Error(t, err)
	}
	t.Setenv("HTTP_PROXY", proxy.String())
	base, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, target.URL, opts)
	require.NoError(t, err)
	t.Setenv("NO_PROXY", "127.0.0.0/8, localhost")
	bypass, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, target.URL, opts)
	require.NoError(t, err)
	t.Setenv("REQUEST_METHOD", "GET")
	_, err = goyla.NewClientWithOptions(t.Context(), testLogger{}, false, target.URL, opts)
	assert.Error(t, err)
	_, err = goyla.NewClientWithOptions(t.Context(), testLogger{}, false, "invalid", opts)
	assert.Error(t, err)
	t.Setenv("REQUEST_METHOD", "")
	direct, err := goyla.NewClient(t.Context(), testLogger{}, false, target.URL)
	require.NoError(t, err)
	for _, c := range []goyla.Client{direct, bypass, base} {
		_, status, err := c.Get("/")
		require.NoError(t, err)
		assert.Equal(t, http.StatusNoContent, status)
	}
	assert.Equal(t, int32(1), tunnels.Load())
	t.Setenv("NO_PROXY", "")
	t.Setenv("HTTPS_PROXY", proxy.String())
	tlsTarget := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	t.Cleanup(tlsTarget.Close)
	proxied, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, tlsTarget.URL, opts)
	require.NoError(t, err)
	proxied, err = proxied.WithCertificate(tlsTarget.Certificate().Raw, false)
	require.NoError(t, err)
	_, status, err := proxied.Get("/")
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, status)
	assert.Equal(t, int32(2), tunnels.Load())
}

// TestProxyIPv6 connects to an IPv6 loopback proxy without forwarding traffic externally.
func TestProxyIPv6(t *testing.T) {
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skip("IPv6 loopback unavailable")
	}
	proxy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodConnect, r.Method)
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	require.NoError(t, proxy.Listener.Close())
	proxy.Listener = ln
	proxy.Start()
	t.Cleanup(proxy.Close)
	u, err := url.Parse(proxy.URL)
	require.NoError(t, err)
	for _, dual := range []bool{false, true} {
		opts := goyla.ProxyOptions{URL: u, DualStack: dual}
		c, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, "http://127.0.0.1:1", goyla.Options{Proxy: &opts})
		require.NoError(t, err)
		_, _, err = c.Get("/")
		assert.ErrorContains(t, err, "407", "DualStack=%t", dual)
	}
}
