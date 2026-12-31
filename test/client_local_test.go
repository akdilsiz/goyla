package test

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
)

func TestRest_CopyHeadersIsolated(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("x-api-token")
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	base, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	assert.Nil(t, err)

	base.Copy().Auth("copy-token", "secret")

	_, status, err := base.Get("/")
	assert.Nil(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "", got)
}

func TestRest_NonBytesBodyReturnsError(t *testing.T) {
	rst, err := http_client.NewClient(t.Context(), testLogger{}, false, "http://127.0.0.1:1")
	assert.Nil(t, err)

	_, status, err := rst.Post("/", "not bytes")
	assert.NotNil(t, err)
	assert.Equal(t, -1, status)
}

func TestRest_FingerprintMismatchRejected(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	rst, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	assert.Nil(t, err)

	rst, err = rst.WithCertificate(srv.Certificate().Raw, true)
	assert.Nil(t, err)

	_, _, err = rst.WithFingerprint("deadbeef").Get("/")
	assert.NotNil(t, err)
}

func TestRest_CanceledContextFailsFast(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	rst, err := http_client.NewClient(ctx, testLogger{}, false, "http://127.0.0.1:1")
	assert.Nil(t, err)

	_, status, err := rst.Get("/")
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, -1, status)
}

func TestRest_CertificateDoesNotLeakToOriginal(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	base, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	assert.Nil(t, err)

	_, err = base.Copy().WithCertificate(srv.Certificate().Raw, false)
	assert.Nil(t, err)

	// The original never received the test CA, so it must still reject the server.
	_, _, err = base.Get("/")
	assert.NotNil(t, err)
}

// startClosingServer answers every request on a connection and then closes it
// without announcing it, so the client keeps a stale connection in its pool.
// The returned channel receives once per closed connection.
func startClosingServer(t *testing.T) (string, *atomic.Int32, chan struct{}) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	assert.Nil(t, err)

	accepted := &atomic.Int32{}
	closed := make(chan struct{}, 16)

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			accepted.Add(1)

			go func() {
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err == nil {
					_, _ = io.Copy(io.Discard, req.Body)
					_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 16\r\n\r\n{\"success\":true}"))
				}

				_ = conn.Close()
				closed <- struct{}{}
			}()
		}
	}()

	t.Cleanup(func() { _ = listener.Close() })

	return "http://" + listener.Addr().String(), accepted, closed
}

func TestRest_StaleConnectionGetRetried(t *testing.T) {
	addr, accepted, closed := startClosingServer(t)

	rst, err := http_client.NewClient(t.Context(), testLogger{}, false, addr)
	assert.Nil(t, err)

	_, status, err := rst.Get("/")
	assert.Nil(t, err)
	assert.Equal(t, http.StatusOK, status)
	<-closed

	// The pooled connection is now dead; the idempotent GET must succeed on a new one.
	_, status, err = rst.Get("/")
	assert.Nil(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, int32(2), accepted.Load())
}

func TestRest_StaleConnectionPostNotRetried(t *testing.T) {
	addr, accepted, closed := startClosingServer(t)

	rst, err := http_client.NewClient(t.Context(), testLogger{}, false, addr)
	assert.Nil(t, err)

	_, status, err := rst.Post("/", []byte(`{}`))
	assert.Nil(t, err)
	assert.Equal(t, http.StatusOK, status)
	<-closed

	// A non-idempotent request is never replayed, so the stale connection surfaces the error.
	_, status, err = rst.Post("/", []byte(`{}`))
	assert.NotNil(t, err)
	assert.Equal(t, -1, status)
	assert.Equal(t, int32(1), accepted.Load())
}

func TestRest_ZeroOptionsMatchNewClient(t *testing.T) {
	var opened atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	assert.Equal(t, 15*time.Second, http_client.DefaultReadTimeout)
	assert.Equal(t, 15*time.Second, http_client.DefaultWriteTimeout)
	assert.Equal(t, 15*time.Second, http_client.DefaultMaxConnWaitTimeout)
	assert.Equal(t, 15*time.Second, http_client.DefaultMaxConnDuration)
	assert.Equal(t, 15*time.Second, http_client.DefaultMaxIdleConnDuration)

	plain, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	assert.Nil(t, err)

	zero, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		ReadTimeout:         -time.Second,
		MaxConnDuration:     -time.Second,
		MaxIdleConnDuration: -time.Second,
	})
	assert.Nil(t, err)

	for _, rst := range []http_client.Client{plain, zero} {
		opened.Store(0)

		for i := 0; i < 2; i++ {
			_, status, err := rst.Get("/")
			assert.Nil(t, err)
			assert.Equal(t, http.StatusOK, status)
		}

		// Both reuse one keep-alive connection: invalid options fell back to the defaults.
		assert.Equal(t, int32(1), opened.Load())
	}
}

func TestRest_OptionsReadTimeoutApplied(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer srv.Close()
	defer close(release)

	rst, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		ReadTimeout: 50 * time.Millisecond,
	})
	assert.Nil(t, err)

	start := time.Now()
	_, status, err := rst.Post("/", []byte(`{}`))
	assert.NotNil(t, err)
	assert.Equal(t, -1, status)
	assert.Less(t, time.Since(start), 10*time.Second)
}

func TestRest_OptionsMaxConnDurationApplied(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	stats := &http_client.ConnStats{}
	rst, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		MaxConnDuration: time.Nanosecond,
		Stats:           stats,
	})
	assert.Nil(t, err)

	for i := 0; i < 2; i++ {
		_, status, err := rst.Get("/")
		assert.Nil(t, err)
		assert.Equal(t, http.StatusOK, status)
	}

	// Every connection is older than the limit on first use, so none is reused.
	assert.Equal(t, int64(2), stats.Opened())
	assert.Equal(t, int64(2), stats.Closed())
}

func TestRest_ConnStatsCountsOpenAndClose(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	stats := &http_client.ConnStats{}
	rst, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		DialTimeout:  time.Second,
		TCPKeepAlive: time.Second,
		Stats:        stats,
	})
	assert.Nil(t, err)

	for i := 0; i < 2; i++ {
		_, status, err := rst.Get("/")
		assert.Nil(t, err)
		assert.Equal(t, http.StatusOK, status)
	}

	assert.Equal(t, int64(1), stats.Opened())
	assert.Equal(t, int64(0), stats.Closed())
}

func TestRest_NilStatsWithDialOptions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	rst, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		DialTimeout:  time.Second,
		TCPKeepAlive: time.Second,
	})
	assert.Nil(t, err)

	_, status, err := rst.Get("/")
	assert.Nil(t, err)
	assert.Equal(t, http.StatusOK, status)
}

func TestRest_OptionsSurviveWithCertificate(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	stats := &http_client.ConnStats{}
	base, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{Stats: stats})
	assert.Nil(t, err)

	rst, err := base.Copy().WithCertificate(srv.Certificate().Raw, true)
	assert.Nil(t, err)

	_, status, err := rst.Get("/")
	assert.Nil(t, err)
	assert.Equal(t, http.StatusOK, status)

	// The counting dialer was copied into the private client created by WithCertificate.
	assert.Equal(t, int64(1), stats.Opened())
}

// startConnectProxy runs a minimal HTTP CONNECT proxy and counts tunnels.
func startConnectProxy(t *testing.T) (*url.URL, *atomic.Int32) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	assert.Nil(t, err)

	tunnels := &atomic.Int32{}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			go func() {
				defer func() {
					// The test tunnel has no buffered writes to flush during teardown.
					_ = conn.Close()
				}()

				reader := bufio.NewReader(conn)
				req, err := http.ReadRequest(reader)
				if err != nil || req.Method != http.MethodConnect {
					return
				}

				target, err := net.Dial("tcp", req.Host)
				if err != nil {
					return
				}
				defer func() {
					// The test tunnel has no buffered writes to flush during teardown.
					_ = target.Close()
				}()

				tunnels.Add(1)
				_, _ = conn.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))

				go func() { _, _ = io.Copy(target, reader) }()
				_, _ = io.Copy(conn, target)
			}()
		}
	}()

	t.Cleanup(func() { _ = listener.Close() })

	proxyURL, err := url.Parse("http://" + listener.Addr().String())
	assert.Nil(t, err)

	return proxyURL, tunnels
}

func TestRest_OptionsSurviveWithProxy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	proxyURL, tunnels := startConnectProxy(t)

	stats := &http_client.ConnStats{}
	base, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		DialTimeout: time.Second,
		Stats:       stats,
	})
	assert.Nil(t, err)

	_, status, err := base.Copy().WithProxy(proxyURL).Get("/")
	assert.Nil(t, err)
	assert.Equal(t, http.StatusOK, status)

	// The proxy dialer replaced the direct one, was used, and is still counted.
	assert.Equal(t, int32(1), tunnels.Load())
	assert.Equal(t, int64(1), stats.Opened())
}

// startSlowCountingServer counts requests and never answers until release is closed.
func startSlowCountingServer(t *testing.T) (string, *atomic.Int32, chan struct{}) {
	t.Helper()

	requests := &atomic.Int32{}
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		<-release
	}))

	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	return srv.URL, requests, release
}

func TestRest_ReadTimeoutGetNotRetried(t *testing.T) {
	url, requests, _ := startSlowCountingServer(t)

	rst, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, url, http_client.Options{
		ReadTimeout: 100 * time.Millisecond,
	})
	assert.Nil(t, err)

	start := time.Now()
	_, status, err := rst.Get("/")
	assert.NotNil(t, err)
	assert.Equal(t, -1, status)
	assert.Equal(t, int32(1), requests.Load())
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestRest_RetryPolicyKeptAfterWithCertificate(t *testing.T) {
	requests := &atomic.Int32{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		<-r.Context().Done()
	}))
	defer srv.Close()

	base, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		ReadTimeout: 100 * time.Millisecond,
	})
	assert.Nil(t, err)

	rst, err := base.Copy().WithCertificate(srv.Certificate().Raw, true)
	assert.Nil(t, err)

	_, _, err = rst.Get("/")
	assert.NotNil(t, err)
	assert.Equal(t, int32(1), requests.Load())
}

func TestRest_RetryPolicyKeptAfterWithProxy(t *testing.T) {
	url, requests, _ := startSlowCountingServer(t)
	proxyURL, _ := startConnectProxy(t)

	base, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, url, http_client.Options{
		ReadTimeout: 100 * time.Millisecond,
	})
	assert.Nil(t, err)

	_, _, err = base.Copy().WithProxy(proxyURL).Get("/")
	assert.NotNil(t, err)
	assert.Equal(t, int32(1), requests.Load())
}

// TestPingClientContextAndProxy verifies tunnel reuse and pre-dispatch cancellation.
func TestPingClientContextAndProxy(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, http.MethodHead, r.Method)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	proxy, tunnels := startConnectProxy(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	base, err := http_client.NewClient(ctx, testLogger{}, false, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	c := base.Copy().WithProxy(proxy)
	for range 2 {
		resp, status, err := c.Ping("/health")
		assert.NoError(t, err)
		assert.Equal(t, http.StatusNoContent, status)
		assert.Equal(t, &http_client.Response{}, resp)
	}
	cancel()
	resp, status, err := c.Ping("/health")
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, -1, status)
	assert.Nil(t, resp)
	assert.Equal(t, int32(2), hits.Load())
	assert.Equal(t, int32(1), tunnels.Load())
}
