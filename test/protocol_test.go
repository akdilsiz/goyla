package test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/klauspost/compress/zstd"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// protocolServer checks the actual wire protocol at the peer on every request.
// The HTTP/3 fixture uses only the TLS fixture's certificate, not its TCP port.
func protocolServer(t *testing.T, version goyla.HTTPVersion, handler http.HandlerFunc) (string, []byte) {
	t.Helper()
	checked := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, int(version), r.ProtoMajor)
		if !assert.NotNil(t, r.TLS) {
			return
		}
		if version == goyla.HTTP3 {
			assert.Equal(t, http3.NextProtoH3, r.TLS.NegotiatedProtocol)
			assert.Equal(t, uint16(tls.VersionTLS13), r.TLS.Version)
		} else {
			assert.Equal(t, "h2", r.TLS.NegotiatedProtocol)
		}
		handler(w, r)
	})
	tcp := httptest.NewUnstartedServer(checked)
	tcp.EnableHTTP2 = true
	tcp.Config.ReadHeaderTimeout = 3 * time.Second
	tcp.Config.ReadTimeout = 5 * time.Second
	tcp.Config.WriteTimeout = 5 * time.Second
	tcp.Config.IdleTimeout = 5 * time.Second
	tcp.StartTLS()
	der := tcp.Certificate().Raw
	if version == goyla.HTTP2 {
		t.Cleanup(tcp.Close)
		return tcp.URL, der
	}
	config := &tls.Config{Certificates: tcp.TLS.Certificates, MinVersion: tls.VersionTLS13}
	tcp.Close()
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	serveProtocolHTTP3(t, udp, config, checked)
	return "https://" + udp.LocalAddr().String(), der
}

// serveProtocolHTTP3 serves a test-owned socket so address selection tests
// can bind the same port on two different loopback addresses.
func serveProtocolHTTP3(t *testing.T, udp net.PacketConn, config *tls.Config, handler http.HandlerFunc) {
	t.Helper()
	server := &http3.Server{TLSConfig: config, Handler: handler, IdleTimeout: 5 * time.Second, ReadHeaderTimeout: 3 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.Serve(udp) }()
	t.Cleanup(func() {
		assert.NoError(t, server.Close())
		_ = udp.Close() // Serve uses a caller-owned socket.
		select {
		case err := <-done:
			if !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				assert.NoError(t, err)
			}
		case <-time.After(3 * time.Second):
			t.Error("HTTP/3 server did not stop")
		}
	})
}

// hasUDP6Loopback probes the actual socket, not just a localhost record.
// Unexpected errors such as descriptor exhaustion must fail the test.
func hasUDP6Loopback(t *testing.T) bool {
	t.Helper()
	probe, err := net.ListenPacket("udp6", "[::1]:0")
	unsupported := errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EPROTONOSUPPORT)
	if unsupported || errors.Is(err, syscall.EADDRNOTAVAIL) {
		return false
	}
	require.NoError(t, err)
	require.NoError(t, probe.Close())
	return true
}

// TestHTTP3ResolvedOrigin exercises the public client with a DNS-only
// certificate. Neither dialing another IP nor pinning may change the SNI.
func TestHTTP3ResolvedOrigin(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	resolved, err := net.DefaultResolver.LookupIPAddr(ctx, "localhost")
	require.NoError(t, err)
	// Some containers list ::1 even when no UDP6 socket can bind it.
	// Keep the hostname, trust and pin cases active on the available family.
	ipv6 := hasUDP6Loopback(t)
	var ips []net.IPAddr
	for _, addr := range resolved {
		require.True(t, addr.IP.IsLoopback(), "localhost must resolve only to loopback")
		if ipv6 || addr.IP.To4() != nil {
			ips = append(ips, addr)
		}
	}
	require.NotEmpty(t, ips)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		NotBefore: time.Unix(1, 0), NotAfter: time.Unix(4102444800, 0),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, pub, key)
	require.NoError(t, err)
	// An extra certificate sent by the server is not necessarily an issuer.
	other := httptest.NewTLSServer(http.NotFoundHandler())
	unrelated := other.Certificate().Raw
	other.Close()
	for _, mode := range []string{"first", "silent-first", "untrusted-first", "unrelated-pin"} {
		t.Run(mode, func(t *testing.T) {
			index := 0
			if mode == "silent-first" {
				for index < len(ips) && ips[0].IP.Equal(ips[index].IP) {
					index++
				}
				if index == len(ips) {
					t.Skip("localhost has no second loopback address")
				}
			}
			udp, err := net.ListenPacket("udp", net.JoinHostPort(ips[index].String(), "0"))
			require.NoError(t, err)
			_, port, err := net.SplitHostPort(udp.LocalAddr().String())
			require.NoError(t, err)
			authority := net.JoinHostPort("localhost", port)
			var hits atomic.Int32
			cfg := &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{{Certificate: [][]byte{der, unrelated}, PrivateKey: key}},
			}
			serveProtocolHTTP3(t, udp, cfg, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				assert.Equal(t, authority, r.Host)
				assert.Equal(t, "localhost", r.TLS.ServerName)
				assert.Equal(t, http3.NextProtoH3, r.TLS.NegotiatedProtocol)
				assert.Equal(t, http.MethodPost, r.Method)
				body, err := io.ReadAll(io.LimitReader(r.Body, 6))
				if assert.NoError(t, err) {
					assert.Equal(t, "Bilge", string(body))
				}
				w.WriteHeader(http.StatusNoContent)
			})
			var silent net.PacketConn
			if mode == "silent-first" {
				silent, err = net.ListenPacket("udp", net.JoinHostPort(ips[0].String(), port))
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, silent.Close()) })
			}
			life, stop := context.WithCancel(ctx)
			defer stop()
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(life, testLogger{}, false, "https://"+authority, goyla.Options{
				HTTPVersion: goyla.HTTP3, Stats: stats, DialTimeout: 1500 * time.Millisecond,
			})
			require.NoError(t, err)
			if mode != "untrusted-first" {
				c, err = c.WithCertificate(der, false)
				require.NoError(t, err)
			}
			pin := sha256.Sum256(der) // Goyla's existing full-DER pin format.
			if mode == "unrelated-pin" {
				pin = sha256.Sum256(unrelated)
			}
			c.WithFingerprint(hex.EncodeToString(pin[:]))
			_, status, err := c.Copy().Post("/write", []byte("Bilge"))
			if mode == "untrusted-first" || mode == "unrelated-pin" {
				require.Error(t, err)
				if mode == "untrusted-first" {
					var unknown x509.UnknownAuthorityError
					require.ErrorAs(t, err, &unknown)
				} else {
					var transport *quic.TransportError
					require.ErrorAs(t, err, &transport)
					assert.False(t, transport.Remote)
				}
				assert.Equal(t, -1, status)
				assert.Zero(t, hits.Load())
				assert.Zero(t, stats.Opened())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, status)
			assert.Equal(t, int32(1), hits.Load())
			assert.Equal(t, int64(1), stats.Opened())
			if silent != nil {
				require.NoError(t, silent.SetReadDeadline(time.Now().Add(time.Second)))
				var packet [2048]byte
				n, _, err := silent.ReadFrom(packet[:])
				require.NoError(t, err)
				assert.GreaterOrEqual(t, n, 1200, "first address never received the QUIC Initial")
			}
		})
	}
}

// TestHTTPVersions checks negotiation, request identity, all verbs, custom
// trust, pin isolation and connection reuse across client copies.
func TestHTTPVersions(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			const clientHeader = "Client"
			var calls atomic.Int32
			base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, "/api/"+r.Method+"?n=2", r.URL.RequestURI())
				assert.Equal(t, "goyla/"+goyla.Version, r.Header.Get(clientHeader))
				assert.Empty(t, r.Header.Get(proxyAuthHeader))
				assert.Empty(t, r.Header.Get(fasthttp.HeaderAcceptEncoding))
				data, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				switch r.Method {
				case http.MethodPost, http.MethodPut, http.MethodPatch, fasthttp.MethodQuery:
					assert.JSONEq(t, `{"name":"Bilge"}`, string(data))
				default:
					assert.Empty(t, data)
				}
				w.Header().Set(contentHeader, jsonType)
				if r.Method == http.MethodHead {
					w.Header().Set(fasthttp.HeaderContentLength, "123")
					w.WriteHeader(http.StatusOK)
					return
				}
				_, _ = io.WriteString(w, `{"id":7,"name":"Alp"}`)
			})
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithResponse[user](ctx, testLogger{}, false, base+"/api", goyla.Options{
				HTTPVersion: version, RequestFormat: goyla.FormatJSON, ResponseFormat: goyla.FormatJSON, Stats: stats,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			sum := sha256.Sum256(der)
			c.WithFingerprint(hex.EncodeToString(sum[:])).AddRequestHeader(proxyAuthHeader, "synthetic")
			payload := map[string]string{"name": "Bilge"}
			for _, method := range []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "QUERY"} {
				path := "/" + method + "?n=2"
				request := c.Copy()
				var got *user
				var status int
				switch method {
				case "GET":
					got, status, err = request.Get(path)
				case "HEAD":
					got, status, err = request.Ping(path)
				case "POST":
					got, status, err = request.Post(path, payload)
				case "PUT":
					got, status, err = request.Put(path, payload)
				case "PATCH":
					got, status, err = request.Patch(path, payload)
				case "DELETE":
					got, status, err = request.Delete(path)
				case "QUERY":
					got, status, err = request.Query(path, payload)
				}
				require.NoError(t, err, method)
				require.Equal(t, http.StatusOK, status)
				if method == "HEAD" {
					assert.Equal(t, &user{}, got)
				} else {
					assert.Equal(t, &user{ID: 7, Name: "Alp"}, got)
				}
			}
			assert.Equal(t, int64(1), stats.Opened())
			_, _, err = c.Copy().WithFingerprint("wrong").Get("/GET?n=2")
			require.Error(t, err)
			assert.Equal(t, int32(7), calls.Load())
		})
	}
}

// TestHTTPVersionPolicy rejects invalid modes and prevents silent TCP fallback.
func TestHTTPVersionPolicy(t *testing.T) {
	var hits atomic.Int32
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(peer.Close)
	proxy, err := url.Parse(peer.URL)
	require.NoError(t, err)
	for _, opts := range []goyla.Options{
		{HTTPVersion: 99}, {HTTPVersion: goyla.HTTP3, Proxy: &goyla.ProxyOptions{URL: proxy}},
	} {
		_, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, peer.URL, opts)
		require.Error(t, err)
	}
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		opts := goyla.Options{HTTPVersion: version, DialTimeout: 300 * time.Millisecond}
		_, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, "http://127.0.0.1", opts)
		require.Error(t, err)
		c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, peer.URL, opts)
		require.NoError(t, err)
		_, err = c.WithCertificate(peer.Certificate().Raw, true)
		require.Error(t, err)
		c, err = c.WithCertificate(peer.Certificate().Raw, false)
		require.NoError(t, err)
		if version == goyla.HTTP3 {
			_, err = goyla.WithProxyOptions(c, goyla.ProxyOptions{URL: proxy})
			require.Error(t, err)
			_, _, err = c.Copy().WithProxy(proxy).Get("/")
			require.Error(t, err)
		}
		_, status, err := c.Get("/")
		cancel()
		require.Error(t, err)
		assert.Equal(t, -1, status)
	}
	assert.Zero(t, hits.Load())
}

// TestHTTP3QUICVersions checks the negotiated wire version on each hop.
// A version change must finish before the sole application write is sent.
func TestHTTP3QUICVersions(t *testing.T) {
	for _, family := range []struct{ name, addr, escapedHost string }{
		{"IPv4", "127.0.0.1:0", "127.0.0.1"},
		{"IPv6", "[::1]:0", "%3A%3A1"},
	} {
		for _, tc := range []struct {
			name      string
			versions  []quic.Version
			want      quic.Version
			proxy     quic.Version
			datagrams bool
		}{
			{"v1", []quic.Version{quic.Version1}, quic.Version1, 0, false},
			{"v2", []quic.Version{quic.Version2}, quic.Version2, 0, false},
			{"dual", []quic.Version{quic.Version2, quic.Version1}, quic.Version1, 0, false},
			{"datagram-v1-to-v2", []quic.Version{quic.Version2}, quic.Version2, quic.Version1, true},
			{"capsule-v2-to-v1", []quic.Version{quic.Version1}, quic.Version1, quic.Version2, false},
			{"capsule-v2-to-v2", []quic.Version{quic.Version2}, quic.Version2, quic.Version2, false},
		} {
			t.Run(family.name+"/"+tc.name, func(t *testing.T) {
				if family.name == "IPv6" && !hasUDP6Loopback(t) {
					t.Skip("IPv6 UDP loopback unavailable")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
				defer cancel()
				var hits, tunnels atomic.Int32
				cfg := quic.Config{Versions: tc.versions}
				_, base, der := http3LifecyclePeer(t, family.addr, cfg, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
					hits.Add(1)
					state := conn.ConnectionState()
					assert.Equal(t, tc.want, state.Version)
					assert.False(t, state.Used0RTT)
					assert.Equal(t, http.MethodPost, r.Method)
					assert.Equal(t, "/write", r.URL.Path)
					body, err := io.ReadAll(r.Body)
					if !assert.NoError(t, err) {
						return
					}
					assert.Equal(t, "Bilge", string(body))
					w.WriteHeader(http.StatusNoContent)
				})
				stats := &goyla.ConnStats{}
				c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
				require.NoError(t, err)
				c, err = c.WithCertificate(der, false)
				require.NoError(t, err)
				pin := sha256.Sum256(der) // Existing full-DER fingerprint format.
				c.WithFingerprint(hex.EncodeToString(pin[:]))
				var wantTunnels int32
				if tc.proxy != 0 {
					wantTunnels = 1
					origin, err := url.Parse(base)
					require.NoError(t, err)
					target, err := net.ResolveUDPAddr("udp", origin.Host)
					require.NoError(t, err)
					route := connectUDPPeer(t, tc.datagrams, func(w http.ResponseWriter, r *http.Request) {
						tunnels.Add(1)
						assert.Equal(t, http.MethodConnect, r.Method)
						assert.Equal(t, "connect-udp", r.Proto)
						assert.Equal(t, "/.well-known/masque/udp/"+family.escapedHost+"/"+origin.Port()+"/", r.URL.EscapedPath())
						relayTestUDP(t, w, r, target, tc.datagrams)
					}, tc.proxy)
					c, err = goyla.WithConnectUDP(c, route)
					require.NoError(t, err)
				}
				_, code, err := c.Post("/write", []byte("Bilge"))
				require.NoError(t, err)
				assert.Equal(t, http.StatusNoContent, code)
				assert.Equal(t, int32(1), hits.Load())
				assert.Equal(t, wantTunnels, tunnels.Load())
				assert.Equal(t, int64(1), stats.Opened())
				assert.Equal(t, int64(wantTunnels), stats.ProxyOpened())
			})
		}
	}
}

// TestHTTP3ProxyFailClosed uses a reachable, trusted QUIC peer and a warm
// direct pool. An unsupported route must not silently use either one.
func TestHTTP3ProxyFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	proxy, tunnels := startConnectProxy(t)
	t.Setenv("HTTPS_PROXY", proxy.String())
	t.Setenv("NO_PROXY", "*")
	var hits atomic.Int32
	base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Empty(t, r.Header.Get(proxyAuthHeader))
		assert.Equal(t, "/direct", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	})
	stats := &goyla.ConnStats{}
	opts := goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats}
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, opts)
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	_, status, err := c.Get("/direct")
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, status)

	for _, route := range []goyla.ProxyOptions{
		{URL: proxy}, {URL: proxy, NoProxy: []string{"*"}}, {FromEnvironment: true},
		{URL: &url.URL{Scheme: "socks5h", Host: proxy.Host}},
	} {
		configured := opts
		configured.Proxy = &route
		_, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, configured)
		require.Error(t, err)
		_, err = goyla.WithProxyOptions(c, route)
		require.Error(t, err)
	}

	blocked := c.Copy().WithProxy(proxy)
	got, status, err := blocked.Copy().Get("/blocked")
	require.Error(t, err)
	assert.Nil(t, got)
	assert.Equal(t, -1, status)
	err = goyla.StreamJSONL(ctx, blocked, "/blocked", func(int) error {
		return errors.New("unexpected proxied row")
	})
	require.Error(t, err)
	require.Equal(t, int32(1), hits.Load())
	require.Equal(t, int64(1), stats.Opened())

	// Only an explicit direct copy can clear the failed route. Its fresh
	// pool must not disturb the original client's warm connection.
	direct, err := goyla.WithoutProxy(blocked)
	require.NoError(t, err)
	for _, client := range []goyla.Client{direct, c} {
		_, status, err = client.Get("/direct")
		require.NoError(t, err)
		assert.Equal(t, http.StatusNoContent, status)
	}
	_, _, err = blocked.Get("/blocked")
	require.Error(t, err)
	assert.Equal(t, int32(3), hits.Load())
	assert.Equal(t, int64(2), stats.Opened())
	assert.Zero(t, tunnels.Load())
}

// TestHTTPMultiplexing holds two streams on one connection. Canceling one
// must leave the other active and the same connection available for reuse.
func TestHTTPMultiplexing(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			first, second := make(chan struct{}), make(chan struct{})
			finish, disconnected := make(chan struct{}), make(chan struct{})
			base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/check" {
					_, _ = io.WriteString(w, `{"success":true}`)
					return
				}
				w.Header().Set(contentHeader, jsonlType)
				_, _ = io.WriteString(w, "1\n")
				if !assert.NoError(t, http.NewResponseController(w).Flush()) {
					return
				}
				if r.URL.Path == "/first" {
					select {
					case <-r.Context().Done():
						close(disconnected)
					case <-ctx.Done():
					}
					return
				}
				select {
				case <-finish:
					_, _ = io.WriteString(w, "2\n")
				case <-r.Context().Done():
				case <-ctx.Done():
				}
			})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{HTTPVersion: version, Stats: stats})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			one, stop := context.WithCancel(ctx)
			defer stop()
			firstResult, secondResult := make(chan error, 1), make(chan error, 1)
			go func() {
				firstResult <- goyla.StreamJSONL(one, c, "/first", func(n int) error {
					if n != 1 {
						return errors.New("unexpected first stream record")
					}
					close(first)
					return nil
				})
			}()
			select {
			case <-first:
			case err := <-firstResult:
				t.Fatalf("first stream ended early: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			var rows []int
			go func() {
				secondResult <- goyla.StreamJSONL(ctx, c.Copy(), "/second", func(n int) error {
					rows = append(rows, n)
					if len(rows) == 1 {
						close(second)
					}
					return nil
				})
			}()
			select {
			case <-second:
			case err := <-secondResult:
				t.Fatalf("second stream ended early: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			stop()
			select {
			case err := <-firstResult:
				require.ErrorIs(t, err, context.Canceled)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case <-disconnected:
			case <-ctx.Done():
				t.Fatal("peer did not observe stream cancellation")
			}
			close(finish)
			select {
			case err := <-secondResult:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assert.Equal(t, []int{1, 2}, rows)
			got, _, err := c.Get("/check")
			require.NoError(t, err)
			assert.True(t, got.GetSuccess())
			assert.Equal(t, int64(1), stats.Opened())
			cancel()
			require.Eventually(t, func() bool { return stats.Closed() == 1 }, 2*time.Second, time.Millisecond*10)
		})
	}
}

// TestHTTPProtocolResponses exercises compressed bodies, streamed records,
// error statuses and origin boundaries through the same API on both wires.
func TestHTTPProtocolResponses(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			for _, coding := range []goyla.Compression{goyla.CompressionGzip, goyla.CompressionDeflate, goyla.CompressionBrotli, goyla.CompressionZstd} {
				t.Run(string(coding), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
					defer cancel()
					var hits atomic.Int32
					lines := compressedFixture(t, coding, []byte("1\n2\n"))
					large := compressedFixture(t, coding, make([]byte, 1025))
					base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
						hits.Add(1)
						assert.Equal(t, string(coding), r.Header.Get(fasthttp.HeaderAcceptEncoding))
						switch r.URL.Path {
						case "/echo":
							assert.Equal(t, string(coding), r.Header.Get(fasthttp.HeaderContentEncoding))
							w.Header().Set(contentHeader, jsonType)
							w.Header().Set(fasthttp.HeaderContentEncoding, string(coding))
							_, err := io.Copy(w, r.Body)
							assert.NoError(t, err)
						case "/rows":
							w.Header().Set(contentHeader, jsonlType)
							w.Header().Set(fasthttp.HeaderContentEncoding, string(coding))
							_, _ = w.Write(lines)
						case "/large":
							w.Header().Set(fasthttp.HeaderContentEncoding, string(coding))
							_, _ = w.Write(large)
						case "/redirect":
							w.Header().Set(fasthttp.HeaderLocation, "/other")
							w.WriteHeader(http.StatusTemporaryRedirect)
						case "/denied":
							http.Error(w, "denied", http.StatusUnauthorized)
						default:
							t.Error("unexpected dispatch")
						}
					})
					c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
						HTTPVersion: version, RequestCompression: coding, AcceptCompression: []goyla.Compression{coding},
						RequestFormat: goyla.FormatJSON, MaxResponseBytes: 1024,
					})
					require.NoError(t, err)
					c, err = c.WithCertificate(der, false)
					require.NoError(t, err)
					var dst user
					item := user{Name: "Bilge", ID: 7}
					got, _, err := c.Copy().WithCustomResponse(&dst).Post("/echo", map[string]any{"success": true, "data": item})
					require.NoError(t, err)
					assert.True(t, got.GetSuccess())
					assert.Equal(t, item, dst)
					var rows []int
					err = goyla.StreamJSONL(ctx, c, "/rows", func(n int) error { rows = append(rows, n); return nil })
					require.NoError(t, err)
					assert.Equal(t, []int{1, 2}, rows)
					_, status, err := c.Get("/large")
					require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
					assert.Equal(t, -1, status)
					_, status, err = c.Get("/redirect")
					require.NoError(t, err)
					assert.Equal(t, http.StatusTemporaryRedirect, status)
					got, status, err = c.Get("/denied")
					require.NoError(t, err)
					assert.Equal(t, http.StatusUnauthorized, status)
					assert.Equal(t, "unauthorized", got.GetMessage())
					_, _, err = c.Get(":1234/other")
					require.Error(t, err)
					_, _, err = c.Copy().AddRequestHeader(fasthttp.HeaderUpgrade, "websocket").Get("/other")
					require.Error(t, err)
					assert.Equal(t, int32(5), hits.Load())
				})
			}
		})
	}
}

// TestHTTP3ZstdWindow distinguishes the decoder memory budget from the wire
// size. Both frames have the same one-byte body and fit the HTTP byte limit.
func TestHTTP3ZstdWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
		h := zstd.Header{WindowSize: 1 << 10}
		if r.URL.Path == "/large-window" {
			h.WindowSize = 16 << 20
		}
		frame, err := h.AppendTo(nil)
		if !assert.NoError(t, err) {
			return
		}
		// Last raw block with length one, followed by its payload.
		frame = append(frame, 9, 0, 0, 42)
		assert.Less(t, len(frame), 1024)
		w.Header().Set(contentHeader, binaryType)
		w.Header().Set(fasthttp.HeaderContentEncoding, string(goyla.CompressionZstd))
		_, err = w.Write(frame)
		assert.NoError(t, err)
	})
	c, err := goyla.NewClientWithResponse[[]byte](ctx, testLogger{}, false, base, goyla.Options{
		HTTPVersion: goyla.HTTP3, ResponseFormat: goyla.FormatBinary,
		AcceptCompression: []goyla.Compression{goyla.CompressionZstd}, MaxResponseBytes: 1024,
	})
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	got, status, err := c.Get("/large-window")
	require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
	assert.Nil(t, got)
	assert.Equal(t, -1, status)
	got, status, err = c.Get("/small-window")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, &[]byte{42}, got)
}

// TestHTTPProtocolCharsetLimits checks byte boundaries before conversion to
// UTF-8, after decompression. The second byte of 表 looks like a JSON escape.
func TestHTTPProtocolCharsetLimits(t *testing.T) {
	const line = "\"\x95\x5c\""
	const last = "\"\x93\xfa\""
	const complete = 24
	plain := strings.Repeat(line+"\r\n", complete) + last
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			exact := compressedFixture(t, goyla.CompressionGzip, []byte(plain))
			over := compressedFixture(t, goyla.CompressionGzip, []byte(plain+"\n"))
			require.Less(t, len(over), len(plain), "only decoded size should exceed the limit")
			base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(contentHeader, jsonlType+"; charset=shift_jis")
				var payload []byte
				switch r.URL.Path {
				case "/exact":
					if r.Method == http.MethodPost {
						body, err := io.ReadAll(io.LimitReader(r.Body, 11))
						if !assert.NoError(t, err) {
							return
						}
						assert.Equal(t, line+"\n"+last+"\n", string(body))
						assert.Contains(t, r.Header.Get(contentHeader), "charset=shift_jis")
					}
					w.Header().Set(fasthttp.HeaderContentEncoding, "gzip")
					payload = exact
				case "/total":
					w.Header().Set(fasthttp.HeaderContentEncoding, "gzip")
					payload = over
				case "/line":
					payload = []byte(line + "\r\n\"abc\"\n")
				case "/conflict":
					w.Header().Set(contentHeader, jsonlType+"; charset=utf-8")
					payload = []byte("\"ok\"\n")
				default:
					t.Error("unexpected JSONL path")
					return
				}
				// Split the multibyte character on /line and omit a known length.
				_, err := w.Write(payload[:2])
				if !assert.NoError(t, err) || !assert.NoError(t, http.NewResponseController(w).Flush()) {
					return
				}
				_, err = w.Write(payload[2:])
				assert.NoError(t, err)
			})
			c, err := goyla.NewClientWithResponse[[]string](ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: version, RequestFormat: goyla.FormatJSONL, ResponseFormat: goyla.FormatJSONL,
				RequestCharset: "shift_jis", ResponseCharset: "shift_jis", AcceptCompression: []goyla.Compression{goyla.CompressionGzip},
				MaxJSONLLineBytes: len(line), MaxResponseBytes: len(plain),
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			prefix := make([]string, complete)
			for i := range prefix {
				prefix[i] = "表"
			}
			want := append(prefix, "日")
			for _, tc := range []struct {
				path string
				rows []string
			}{
				{"/line", []string{"表"}}, {"/total", prefix}, {"/conflict", nil}, {"/exact", want},
			} {
				var got []string
				err := goyla.StreamJSONL(ctx, c.Copy(), tc.path, func(s string) error {
					got = append(got, s)
					return nil
				})
				switch tc.path {
				case "/exact":
					require.NoError(t, err)
				case "/total":
					require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
				default:
					require.Error(t, err, tc.path)
				}
				assert.Equal(t, tc.rows, got, tc.path)
			}
			got, code, err := c.Post("/exact", []string{"表", "日"})
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, code)
			assert.Equal(t, &want, got)
		})
	}
}

// TestHTTP2Tunnel checks that CONNECT is used and that trust applies inside it.
func TestHTTP2Tunnel(t *testing.T) {
	var hits atomic.Int32
	base, der := protocolServer(t, goyla.HTTP2, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Empty(t, r.Header.Get(proxyAuthHeader))
		w.WriteHeader(http.StatusNoContent)
	})
	proxy, tunnels := startConnectProxy(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	stats := &goyla.ConnStats{}
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
		HTTPVersion: goyla.HTTP2, Stats: stats, Proxy: &goyla.ProxyOptions{URL: proxy},
	})
	require.NoError(t, err)
	_, _, err = c.Get("/")
	require.Error(t, err)
	assert.Zero(t, hits.Load())
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	_, status, err := c.Get("/")
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, status)
	_, _, err = c.Copy().WithProxy(nil).Get("/")
	require.Error(t, err)
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, int32(2), tunnels.Load())
	assert.Equal(t, int64(2), stats.ProxyOpened())
}

// TestHTTP2ProxyRoutes checks that a rejected CONNECT cannot fall through
// to the trusted origin, even without optional connection counters.
func TestHTTP2ProxyRoutes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var hits, denied atomic.Int32
	base, der := protocolServer(t, goyla.HTTP2, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "/ok", r.URL.Path)
		assert.Empty(t, r.Header.Get(proxyAuthHeader))
		w.WriteHeader(http.StatusNoContent)
	})
	refusal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		denied.Add(1)
		assert.Equal(t, http.MethodConnect, r.Method)
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	t.Cleanup(refusal.Close)
	u, err := url.Parse(refusal.URL)
	require.NoError(t, err)
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{HTTPVersion: goyla.HTTP2})
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	blocked, err := goyla.WithProxyOptions(c, goyla.ProxyOptions{URL: u, NoProxy: []string{" ", "*.localhost"}})
	require.NoError(t, err)
	_, status, err := blocked.Get("/blocked")
	require.Error(t, err)
	assert.Equal(t, -1, status)
	assert.Equal(t, int32(1), denied.Load())
	assert.Zero(t, hits.Load())

	proxy, tunnels := startConnectProxy(t)
	proxied, err := goyla.WithProxyOptions(c, goyla.ProxyOptions{URL: proxy})
	require.NoError(t, err)
	bypass, err := goyla.WithProxyOptions(c, goyla.ProxyOptions{URL: u, NoProxy: []string{"127.0.0.1"}})
	require.NoError(t, err)
	for _, client := range []goyla.Client{proxied, bypass} {
		_, status, err = client.Get("/ok")
		require.NoError(t, err)
		assert.Equal(t, http.StatusNoContent, status)
	}
	assert.Equal(t, int32(2), hits.Load())
	assert.Equal(t, int32(1), tunnels.Load())
	assert.Equal(t, int32(1), denied.Load())

	// A local dial error is not an HTTP status and cannot select a proxy.
	invalid, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, "https://127.0.0.1:65536", goyla.Options{HTTPVersion: goyla.HTTP2})
	require.NoError(t, err)
	_, status, err = invalid.Get("/blocked")
	var address *net.AddrError
	require.ErrorAs(t, err, &address)
	assert.Equal(t, -1, status)
	assert.Equal(t, int32(1), tunnels.Load())
}

// TestHTTPProtocolXMLDeclaration checks the encoding from the XML declaration
// without an HTTP charset. A broken multibyte value must not leak a partial model.
func TestHTTPProtocolXMLDeclaration(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(contentHeader, xmlType)
				title := "\x93\xfa"
				if r.URL.Path == "/bad" {
					title = "\x93"
				}
				_, err := fmt.Fprintf(w, `<?xml version="1.0" encoding="shift_jis"?><book id="7"><title>%s</title></book>`, title)
				assert.NoError(t, err)
			})
			c, err := goyla.NewClientWithResponse[book](ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: version, ResponseFormat: goyla.FormatXML,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			bad, status, err := c.Get("/bad")
			require.Error(t, err)
			assert.Nil(t, bad)
			assert.Equal(t, -1, status)
			got, status, err := c.Get("/good")
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, 7, got.ID)
			assert.Equal(t, "日", got.Title)
		})
	}
}

// TestHTTPProtocolDeadlines checks the same read budget before headers and
// during a blocked body. Neither timeout should poison a subsequent request.
func TestHTTPProtocolDeadlines(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			var hits atomic.Int32
			base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				switch r.URL.Path {
				case "/ok":
					w.WriteHeader(http.StatusNoContent)
					return
				case "/body":
					_, _ = io.WriteString(w, "{")
					if !assert.NoError(t, http.NewResponseController(w).Flush()) {
						return
					}
				}
				select {
				case <-r.Context().Done():
				case <-ctx.Done():
				}
			})
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: version, ReadTimeout: 250 * time.Millisecond,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			for _, path := range []string{"/headers", "/body"} {
				got, status, err := c.Get(path)
				assert.ErrorIs(t, err, context.DeadlineExceeded, path)
				assert.Nil(t, got)
				assert.Equal(t, -1, status)
				require.NoError(t, ctx.Err())
				_, status, err = c.Get("/ok")
				require.NoError(t, err)
				assert.Equal(t, http.StatusNoContent, status)
			}
			assert.Equal(t, int32(4), hits.Load())
		})
	}
}
