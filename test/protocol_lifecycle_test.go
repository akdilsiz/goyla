package test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// TestHTTP1Selection checks that both the zero value and HTTP1 retain the
// original plaintext HTTP/1.1 path, even with an explicit response model.
func TestHTTP1Selection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "HTTP/1.1", r.Proto)
		_, _ = io.WriteString(w, `{"id":7,"name":"Bilge"}`)
	}))
	t.Cleanup(srv.Close)
	for _, version := range []goyla.HTTPVersion{0, goyla.HTTP1} {
		c, err := goyla.NewClientWithResponse[user](t.Context(), testLogger{}, false, srv.URL, goyla.Options{HTTPVersion: version})
		require.NoError(t, err)
		got, status, err := c.Get("/")
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, &user{ID: 7, Name: "Bilge"}, got)
	}
}

// TestHTTP2RequiresALPN uses a trusted TLS peer with no ALPN at all. A
// successful TLS handshake alone must not authorize HTTP/1.1 fallback.
func TestHTTP2RequiresALPN(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, goyla.Options{HTTPVersion: goyla.HTTP2})
	require.NoError(t, err)
	c, err = c.WithCertificateFile(bytes.NewReader(srv.Certificate().Raw), false)
	require.NoError(t, err)
	_, status, err := c.Get("/")
	require.Error(t, err)
	assert.Equal(t, -1, status)
	assert.Zero(t, hits.Load())
}

// TestProtocolBodyLimits checks both known and unknown lengths and verifies
// that a rejected body does not interfere with later requests on the pool.
func TestProtocolBodyLimits(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			payload := []byte{1, 0, 255, 4}
			base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
				assert.NotEmpty(t, r.Host)
				assert.NotEqual(t, "wrong.invalid", r.Host)
				w.Header().Set(contentHeader, binaryType)
				switch r.URL.Path {
				case "/exact":
					_, _ = w.Write(payload)
					return
				case "/wrong-format":
					w.Header().Set(contentHeader, jsonType)
					_, err := io.WriteString(w, "null")
					assert.NoError(t, err)
					return
				case "/cached":
					w.Header().Set(fasthttp.HeaderContentLength, "4096")
					w.WriteHeader(http.StatusNotModified)
					return
				case "/fixed":
					w.Header().Set(fasthttp.HeaderContentLength, "5")
				case "/stream":
					assert.NoError(t, http.NewResponseController(w).Flush())
				}
				_, _ = w.Write([]byte{1, 0, 255, 4, 5})
			})
			c, err := goyla.NewClientWithResponse[[]byte](ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: version, ResponseFormat: goyla.FormatBinary, MaxResponseBytes: len(payload),
			})
			require.NoError(t, err)
			_, err = c.WithCertificateFile(bytes.NewReader(der), true)
			require.Error(t, err)
			c, err = c.WithCertificateFile(bytes.NewReader(der), false)
			require.NoError(t, err)
			c.AddRequestHeader(fasthttp.HeaderHost, "wrong.invalid")
			for _, path := range []string{"/fixed", "/stream"} {
				got, status, err := c.Get(path)
				require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
				assert.Nil(t, got)
				assert.Equal(t, -1, status)
				got, status, err = c.Get("/exact")
				require.NoError(t, err)
				assert.Equal(t, http.StatusOK, status)
				assert.Equal(t, &payload, got)
			}
			// Exactly four bytes fit, but JSON is not a binary response.
			wrong, status, err := c.Get("/wrong-format")
			require.Error(t, err)
			assert.NotErrorIs(t, err, fasthttp.ErrBodyTooLarge)
			assert.Nil(t, wrong)
			assert.Equal(t, -1, status)

			// A 304 describes the cached representation, not a 4096-byte body.
			cached, status, err := c.Get("/cached")
			require.NoError(t, err)
			require.Equal(t, http.StatusNotModified, status)
			require.NotNil(t, cached)
			assert.Empty(t, *cached)
		})
	}
}

// TestHTTP3QuietResponse separates pool idleness from a quiet request.
// After the last row, the short pool timeout must still retire the connection.
func TestHTTP3QuietResponse(t *testing.T) {
	for _, mode := range []string{"direct", "capsule", "datagram"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
			defer cancel()
			var hits, tunnels atomic.Int32
			base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set(contentHeader, jsonlType)
				_, err := io.WriteString(w, "1\n")
				if !assert.NoError(t, err) || !assert.NoError(t, http.NewResponseController(w).Flush()) {
					return
				}
				// Silence is the condition under test, not a synchronization delay.
				select {
				case <-time.After(time.Second):
					_, err = io.WriteString(w, "2\n")
					assert.NoError(t, err)
				case <-r.Context().Done():
				case <-ctx.Done():
				}
			})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: goyla.HTTP3, Stats: stats, MaxIdleConnDuration: 300 * time.Millisecond,
				ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			if mode != "direct" {
				origin, err := url.Parse(base)
				require.NoError(t, err)
				target, err := net.ResolveUDPAddr("udp4", origin.Host)
				require.NoError(t, err)
				route := connectUDPPeer(t, mode == "datagram", func(w http.ResponseWriter, r *http.Request) {
					tunnels.Add(1)
					relayTestUDP(t, w, r, target, mode == "datagram")
				})
				c, err = goyla.WithConnectUDP(c, route)
				require.NoError(t, err)
			}
			var rows []int
			err = goyla.StreamJSONL(ctx, c, "/quiet", func(n int) error {
				rows = append(rows, n)
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, []int{1, 2}, rows)
			assert.Equal(t, int32(1), hits.Load())
			assert.Equal(t, int64(1), stats.Opened())
			if mode != "direct" {
				assert.Equal(t, int32(1), tunnels.Load())
				assert.Equal(t, int64(1), stats.ProxyOpened())
			}
			require.Eventually(t, func() bool {
				return stats.Closed() == 1 && stats.ProxyClosed() == stats.ProxyOpened()
			}, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// TestProtocolIdleRenewal waits for an observed close rather than assuming
// a sleep is long enough. The next POST must open a new connection only once.
func TestProtocolIdleRenewal(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			var hits atomic.Int32
			base, der := protocolServer(t, version, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				assert.Equal(t, http.MethodPost, r.Method)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, r.URL.Path, string(body))
				w.Header().Set(contentHeader, xmlType)
				_, _ = io.WriteString(w, `<book id="7"><title>Bilge</title></book>`)
			})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithResponse[book](ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: version, Stats: stats, MaxIdleConnDuration: 300 * time.Millisecond,
				ResponseFormat: goyla.FormatXML,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			for i, path := range []string{"/one", "/two"} {
				if i == 1 {
					require.Eventually(t, func() bool { return stats.Closed() == 1 }, 5*time.Second, 10*time.Millisecond)
				}
				got, _, err := c.Post(path, []byte(path))
				require.NoError(t, err)
				assert.Equal(t, "Bilge", got.Title)
				assert.Equal(t, 7, got.ID)
				assert.Equal(t, int32(i+1), hits.Load())
				assert.Equal(t, int64(i+1), stats.Opened())
			}
		})
	}
}

// http3LifecyclePeer keeps one origin listening while the first server drains.
// Tests set the loopback address, available versions and stream credit.
func http3LifecyclePeer(t *testing.T, addr string, cfgQUIC quic.Config, handler func(http.ResponseWriter, *http.Request, *quic.Conn)) (*http3.Server, string, []byte) {
	t.Helper()
	tcp := httptest.NewTLSServer(http.NotFoundHandler())
	der := tcp.Certificate().Raw
	cfg := http3.ConfigureTLSConfig(&tls.Config{Certificates: tcp.TLS.Certificates, MinVersion: tls.VersionTLS13})
	tcp.Close()

	cfgQUIC.MaxIdleTimeout = 5 * time.Second
	ln, err := quic.ListenAddr(addr, cfg, &cfgQUIC)
	require.NoError(t, err)
	type connKey struct{}
	attach := func(ctx context.Context, conn *quic.Conn) context.Context {
		return context.WithValue(ctx, connKey{}, conn)
	}
	checked := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, ok := r.Context().Value(connKey{}).(*quic.Conn)
		if !assert.True(t, ok) || !assert.NotNil(t, r.TLS) {
			return
		}
		assert.Equal(t, 3, r.ProtoMajor)
		assert.Equal(t, http3.NextProtoH3, r.TLS.NegotiatedProtocol)
		assert.Equal(t, uint16(tls.VersionTLS13), r.TLS.Version)
		r.Body = http.MaxBytesReader(w, r.Body, 1024)
		handler(w, r, conn)
	})
	first := &http3.Server{ConnContext: attach, Handler: checked, IdleTimeout: 5 * time.Second}
	next := &http3.Server{ConnContext: attach, Handler: checked, IdleTimeout: 5 * time.Second}
	done := make(chan error, 1)
	go func() {
		if err := first.ServeListener(ln); !errors.Is(err, http.ErrServerClosed) {
			done <- err
			return
		}
		done <- next.ServeListener(ln)
	}()
	t.Cleanup(func() {
		assert.NoError(t, ln.Close())
		assert.NoError(t, first.Close())
		assert.NoError(t, next.Close())
		select {
		case err := <-done:
			assert.ErrorIs(t, err, http.ErrServerClosed)
		case <-time.After(3 * time.Second):
			t.Error("HTTP/3 listener did not stop")
		}
	})
	return first, "https://" + ln.Addr().String(), der
}

// TestHTTP3ActiveGoAway keeps a JSONL response open on A. An unsent POST
// must move to B when A drains, without waiting for the last JSONL row.
func TestHTTP3ActiveGoAway(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	finish := make(chan struct{})
	var active, replacement atomic.Pointer[quic.Conn]
	var posts, checks atomic.Int32
	first, base, der := http3LifecyclePeer(t, "127.0.0.1:0", quic.Config{MaxIncomingStreams: 1}, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
		switch r.URL.Path {
		case "/active":
			if !assert.True(t, active.CompareAndSwap(nil, conn), "active stream replayed") {
				return
			}
			w.Header().Set(contentHeader, jsonlType)
			_, err := io.WriteString(w, "1\n")
			if !assert.NoError(t, err) || !assert.NoError(t, http.NewResponseController(w).Flush()) {
				return
			}
			select {
			case <-finish:
				_, err = io.WriteString(w, "2\n")
				assert.NoError(t, err)
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		case "/post":
			posts.Add(1)
			assert.Equal(t, http.MethodPost, r.Method)
			assert.True(t, active.Load() != conn, "POST must run on B")
			replacement.Store(conn)
			body, err := io.ReadAll(r.Body)
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, "Bilge", string(body))
		case "/check":
			checks.Add(1)
			assert.Equal(t, http.MethodGet, r.Method)
			assert.True(t, replacement.Load() == conn, "GET must reuse B")
		default:
			t.Error("unexpected request on HTTP/3 peer")
			return
		}
		_, err := io.WriteString(w, `{"success":true}`)
		assert.NoError(t, err)
	})

	// Only ordinary calls inherit this trace. The JSONL call uses its own ctx.
	var attempts atomic.Int32
	drained := make(chan error, 1)
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		if attempts.Add(1) == 1 {
			assert.True(t, info.Reused, "POST must first select A")
			go func() { drained <- first.Shutdown(ctx) }()
		}
	}}
	stats := &goyla.ConnStats{}
	c, err := goyla.NewClientWithOptions(httptrace.WithClientTrace(ctx, trace), testLogger{}, false, base,
		goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	pin := sha256.Sum256(der) // Goyla pins the full DER with SHA-256.
	c.WithFingerprint(hex.EncodeToString(pin[:]))

	ready, result := make(chan struct{}), make(chan error, 1)
	var rows []int
	go func() {
		result <- goyla.StreamJSONL(ctx, c, "/active", func(row int) error {
			rows = append(rows, row)
			if len(rows) == 1 {
				close(ready)
			}
			return nil
		})
	}()
	select {
	case <-ready:
	case err := <-result:
		t.Fatalf("active stream ended before GOAWAY: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// A is healthy but has no spare stream credit. Neither caller may reach
	// the peer, consume B later or cancel the response holding that credit.
	for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(want.Error(), func(t *testing.T) {
			wait, stop := context.WithTimeout(ctx, 150*time.Millisecond)
			defer stop()
			var selections atomic.Int32
			wait = httptrace.WithClientTrace(wait, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
				selections.Add(1)
				assert.True(t, info.Reused)
				if errors.Is(want, context.Canceled) {
					stop()
				}
			}})
			err := goyla.StreamJSONL(wait, c.Copy(), "/waiting", func(int) error {
				return errors.New("unexpected row on waiting stream")
			})
			require.ErrorIs(t, err, want)
			require.Equal(t, int32(1), selections.Load())
			require.Equal(t, int64(1), stats.Opened())
			require.Zero(t, stats.Closed())
		})
	}

	got, status, err := c.Copy().Post("/post", []byte("Bilge"))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.True(t, got.GetSuccess())
	require.Equal(t, int32(2), attempts.Load())
	require.Equal(t, int32(1), posts.Load())
	require.Equal(t, int64(2), stats.Opened())
	require.Zero(t, stats.Closed(), "A must still be serving the original stream")

	close(finish)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Equal(t, []int{1, 2}, rows)
	select {
	case err := <-drained:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	got, _, err = c.Get("/check")
	require.NoError(t, err)
	assert.True(t, got.GetSuccess())
	assert.Equal(t, int32(1), checks.Load())
	assert.Equal(t, int32(1), posts.Load())
	assert.Equal(t, int64(2), stats.Opened())
	cancel()
	require.Eventually(t, func() bool { return stats.Closed() == 2 }, 2*time.Second, 10*time.Millisecond)
}

// TestHTTP3LostWriteResponse closes the connection after the peer has applied
// a write, without sending headers. A reachable origin must not see a replay.
func TestHTTP3LostWriteResponse(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPatch} {
		for _, payload := range []string{"", "Alp"} {
			t.Run(fmt.Sprintf("%s/%d-bytes", method, len(payload)), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				var applied atomic.Pointer[quic.Conn]
				var writes, attempts, checks atomic.Int32
				_, base, der := http3LifecyclePeer(t, "127.0.0.1:0", quic.Config{MaxIncomingStreams: 1}, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
					if r.URL.Path == "/check" {
						checks.Add(1)
						assert.Equal(t, http.MethodGet, r.Method)
						assert.True(t, applied.Load() != conn, "GET must use a fresh connection")
						_, err := io.WriteString(w, `{"success":true}`)
						assert.NoError(t, err)
						return
					}
					writes.Add(1)
					assert.Equal(t, "/write", r.URL.Path)
					assert.Equal(t, method, r.Method)
					body, err := io.ReadAll(r.Body)
					if !assert.NoError(t, err) {
						return
					}
					assert.Equal(t, payload, string(body))
					assert.True(t, applied.CompareAndSwap(nil, conn), "duplicate write")
					assert.NoError(t, conn.CloseWithError(quic.ApplicationErrorCode(http3.ErrCodeInternalError), ""))
				})
				trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { attempts.Add(1) }}
				c, err := goyla.NewClientWithOptions(httptrace.WithClientTrace(ctx, trace), testLogger{}, false, base,
					goyla.Options{HTTPVersion: goyla.HTTP3})
				require.NoError(t, err)
				c, err = c.WithCertificate(der, false)
				require.NoError(t, err)

				send := c.Post
				if method == http.MethodPatch {
					send = c.Patch
				}
				got, status, err := send("/write", []byte(payload))
				require.ErrorIs(t, err, &http3.Error{Remote: true, ErrorCode: http3.ErrCodeInternalError})
				assert.Nil(t, got)
				assert.Equal(t, -1, status)
				require.NotNil(t, applied.Load())
				require.Equal(t, int32(1), attempts.Load())
				got, _, err = c.Get("/check")
				require.NoError(t, err)
				assert.True(t, got.GetSuccess())
				assert.Equal(t, int32(1), writes.Load())
				assert.Equal(t, int32(1), checks.Load())
				assert.Equal(t, int32(2), attempts.Load())
			})
		}
	}
}

// TestHTTP3RequestRejected differentiates a refusal before processing from
// a lost response. The driver may retry once only with a reusable body.
func TestHTTP3RequestRejected(t *testing.T) {
	for _, tc := range []struct {
		name, method, body string
		attempts, effects  int32
	}{
		{"empty-post", http.MethodPost, "", 2, 1},
		{"post", http.MethodPost, "Alp", 1, 0},
		{"patch", http.MethodPatch, "Bilge", 1, 0},
		{"put", http.MethodPut, "Hakan", 2, 1},
		{"query", "QUERY", "Deniz", 2, 1},
		{"twice", http.MethodPut, "Can", 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			var attempts, effects atomic.Int32
			var first atomic.Pointer[quic.Conn]
			_, base, der := http3LifecyclePeer(t, "127.0.0.1:0", quic.Config{MaxIncomingStreams: 1}, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
				n := attempts.Add(1)
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, "/operation", r.URL.Path)
				body, err := io.ReadAll(r.Body)
				if !assert.NoError(t, err) {
					return
				}
				assert.Equal(t, tc.body, string(body))
				if n == 1 {
					first.Store(conn)
				} else {
					assert.True(t, first.Load() != conn, "retry must use a new connection")
				}
				if n == 1 || tc.name == "twice" {
					streamer, ok := w.(http3.HTTPStreamer)
					if assert.True(t, ok) {
						streamer.HTTPStream().CancelWrite(quic.StreamErrorCode(http3.ErrCodeRequestRejected))
					}
					return
				}
				effects.Add(1)
				w.WriteHeader(http.StatusNoContent)
			})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			c.AddRequestHeader(contentHeader, "application/octet-stream")
			send := c.Post
			switch tc.method {
			case http.MethodPut:
				send = c.Put
			case http.MethodPatch:
				send = c.Patch
			case "QUERY":
				send = c.Query
			}
			_, status, err := send("/operation", []byte(tc.body))
			if tc.effects == 0 {
				require.ErrorIs(t, err, &http3.Error{Remote: true, ErrorCode: http3.ErrCodeRequestRejected})
				assert.Equal(t, -1, status)
			} else {
				require.NoError(t, err)
				assert.Equal(t, http.StatusNoContent, status)
			}
			assert.Equal(t, tc.attempts, attempts.Load())
			assert.Equal(t, tc.effects, effects.Load())
			require.Equal(t, int64(tc.attempts), stats.Opened())
			require.NotNil(t, first.Load())
			cancel()
			// The first connection is no longer in the driver's reuse map.
			// Both the peer and the client must see it close before idle expiry.
			require.Eventually(t, func() bool {
				return stats.Closed() == stats.Opened() && first.Load().Context().Err() != nil
			}, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// TestHTTP3EarlyResponse returns a final status before the upload fits in
// the receive window. Reusing the caller buffer must not affect the next POST.
func TestHTTP3EarlyResponse(t *testing.T) {
	for _, earlyStatus := range []int{http.StatusRequestEntityTooLarge, http.StatusNoContent} {
		t.Run(http.StatusText(earlyStatus), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			var writes, hits atomic.Int32
			const size = 1 << 20
			base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				assert.Equal(t, http.MethodPost, r.Method)
				if r.URL.Path == "/early" {
					assert.Equal(t, int64(size), r.ContentLength)
					var first [1]byte
					_, err := io.ReadFull(r.Body, first[:])
					if !assert.NoError(t, err) {
						return
					}
					assert.Equal(t, byte('a'), first[0])
					assert.Zero(t, writes.Load(), "upload completed before the response")
					w.WriteHeader(earlyStatus)
					return
				}
				assert.Equal(t, "/next", r.URL.Path)
				body, err := io.ReadAll(io.LimitReader(r.Body, 17))
				if assert.NoError(t, err) {
					assert.Equal(t, "bbbbbbbbbbbbbbbb", string(body))
				}
				w.WriteHeader(http.StatusNoContent)
			})
			trace := &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { writes.Add(1) }}
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(httptrace.WithClientTrace(ctx, trace), testLogger{}, false, base,
				goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			payload := bytes.Repeat([]byte{'a'}, size)
			_, status, err := c.Post("/early", payload)
			require.NoError(t, err)
			require.Equal(t, earlyStatus, status)
			for i := range payload {
				payload[i] = 'b'
			}
			_, status, err = c.Copy().Post("/next", payload[:16])
			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, status)
			assert.Equal(t, int32(2), hits.Load())
			assert.Equal(t, int64(1), stats.Opened())
			require.Eventually(t, func() bool { return writes.Load() == 2 }, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// TestHTTP3Backpressure stalls a JSONL consumer until the sender runs out
// of stream credit. A sibling must still make progress on that connection.
func TestHTTP3Backpressure(t *testing.T) {
	for _, mode := range []string{"resume", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			slow, stop := context.WithCancel(ctx)
			defer stop()
			paused, release := make(chan struct{}), make(chan struct{})
			blocked, written := make(chan struct{}), make(chan error, 1)
			var active atomic.Pointer[quic.Conn]
			var probes atomic.Int32
			// The pinned driver advertises 512 KiB initially. Headers and
			// framing leave room for only 15 more complete 32 KiB records.
			const chunk, queued = 32 << 10, 15
			const count = queued + 2
			_, base, der := http3LifecyclePeer(t, "127.0.0.1:0", quic.Config{MaxIncomingStreams: 2}, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
				if r.URL.Path == "/probe" {
					assert.True(t, conn == active.Load(), "probe switched connections")
					probes.Add(1)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				if !assert.Equal(t, "/slow", r.URL.Path) || !assert.True(t, active.CompareAndSwap(nil, conn)) {
					return
				}
				streamer, ok := w.(http3.HTTPStreamer)
				if !assert.True(t, ok) {
					return
				}
				w.Header().Set(contentHeader, jsonlType)
				controller := http.NewResponseController(w)
				if !assert.NoError(t, controller.SetWriteDeadline(time.Now().Add(5*time.Second))) || !assert.NoError(t, controller.Flush()) {
					return
				}
				stream := streamer.HTTPStream()
				defer func() { _ = stream.Close() }() // Cancellation may already have reset this stream.
				if _, err := stream.Write([]byte("0\n")); !assert.NoError(t, err) {
					return
				}
				select {
				case <-paused:
				case <-ctx.Done():
					return
				}
				for i := 1; i <= queued; i++ {
					row := fmt.Appendf(nil, "%*d\n", chunk-1, i)
					if !assert.NoError(t, stream.TryWriteAll(row)) {
						return
					}
				}
				last := fmt.Appendf(nil, "%*d\n", chunk-1, queued+1)
				if !assert.ErrorIs(t, stream.TryWriteAll(last), quic.ErrWouldBlock) {
					return
				}
				// Unlike TryWriteAll, Write can buffer a final packet without
				// stream credit. Leave a whole extra record beyond that window.
				last = fmt.Appendf(last, "%*d\n", chunk-1, count)
				close(blocked)
				_, err := stream.Write(last)
				written <- err
			})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: goyla.HTTP3, Stats: stats, MaxJSONLLineBytes: chunk - 1, MaxResponseBytes: count*chunk + 2,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			result := make(chan error, 1)
			rows := 0
			go func() {
				result <- goyla.StreamJSONL(slow, c, "/slow", func(n int) error {
					if n != rows {
						return fmt.Errorf("row %d arrived at index %d", n, rows)
					}
					rows++
					if n == 0 {
						close(paused)
						select {
						case <-release:
						case <-slow.Done():
							return slow.Err()
						}
					}
					return nil
				})
			}()
			select {
			case <-blocked:
			case err := <-result:
				t.Fatalf("stream ended before backpressure: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			probe := func() {
				t.Helper()
				_, status, err := c.Copy().Get("/probe")
				require.NoError(t, err)
				require.Equal(t, http.StatusNoContent, status)
				require.Equal(t, int64(1), stats.Opened())
			}
			probe()
			select {
			case err := <-written:
				t.Fatalf("last write completed while paused: %v", err)
			default:
			}
			if mode == "cancel" {
				stop()
			} else {
				close(release)
			}
			select {
			case err := <-result:
				if mode == "cancel" {
					require.ErrorIs(t, err, context.Canceled)
					assert.Equal(t, 1, rows)
				} else {
					require.NoError(t, err)
					assert.Equal(t, count+1, rows)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-written:
				if mode == "cancel" {
					var reset *quic.StreamError
					require.ErrorAs(t, err, &reset)
					assert.True(t, reset.Remote)
				} else {
					require.NoError(t, err)
				}
			case <-ctx.Done():
				t.Fatal("the sender stayed blocked")
			}
			probe()
			assert.Equal(t, int32(2), probes.Load())
			cancel()
			require.Eventually(t, func() bool { return stats.Closed() == 1 }, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// TestHTTP3StreamCredit holds the peer's only request stream. Canceled
// waiters must never reach a handler when credit is returned to the pool.
func TestHTTP3StreamCredit(t *testing.T) {
	for _, mode := range []string{"release", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			owner, shutdown := context.WithCancel(ctx)
			defer shutdown()
			started, release := make(chan struct{}), make(chan struct{})
			var active atomic.Pointer[quic.Conn]
			var hits atomic.Int32
			_, base, der := http3LifecyclePeer(t, "127.0.0.1:0", quic.Config{MaxIncomingStreams: 1}, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
				hits.Add(1)
				if r.URL.Path == "/holder" {
					if !assert.True(t, active.CompareAndSwap(nil, conn)) {
						return
					}
					close(started)
					select {
					case <-release:
						w.WriteHeader(http.StatusNoContent)
					case <-r.Context().Done():
					case <-ctx.Done():
					}
					return
				}
				assert.True(t, active.Load() == conn, "a queued request opened a separate connection")
				assert.Equal(t, "release", mode)
				if r.URL.Path != "/one" && r.URL.Path != "/two" {
					t.Error("a canceled or expired waiter reached the server")
					return
				}
				w.Header().Set(contentHeader, jsonlType)
				_, err := fmt.Fprintf(w, "%q\n", r.URL.Path)
				assert.NoError(t, err)
			})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(owner, testLogger{}, false, base, goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			holder := make(chan error, 1)
			go func() {
				_, _, err := c.Get("/holder")
				holder <- err
			}()
			select {
			case <-started:
			case err := <-holder:
				t.Fatalf("holder ended before credit was occupied: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			// Get each caller as far as selecting the occupied connection.
			// Completion order of the surviving requests is intentionally free.
			queue := func(wait context.Context, path string) <-chan error {
				t.Helper()
				selected, result := make(chan struct{}), make(chan error, 1)
				var seen atomic.Bool
				trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
					assert.True(t, info.Reused)
					if !seen.Swap(true) {
						close(selected)
					}
				}}
				go func() {
					var rows []string
					err := goyla.StreamJSONL(httptrace.WithClientTrace(wait, trace), c.Copy(), path, func(row string) error {
						rows = append(rows, row)
						return nil
					})
					if err == nil {
						assert.Equal(t, []string{path}, rows)
					} else {
						assert.Empty(t, rows)
					}
					result <- err
				}()
				select {
				case <-selected:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				return result
			}
			await := func(done <-chan error, want error) {
				t.Helper()
				select {
				case err := <-done:
					require.ErrorIs(t, err, want)
				case <-ctx.Done():
					t.Fatal("waiting request did not terminate")
				}
			}
			leaving, stop := context.WithCancel(ctx)
			defer stop()
			one := queue(ctx, "/one")
			canceled := queue(leaving, "/canceled")
			two := queue(ctx, "/two")
			stop()
			await(canceled, context.Canceled)
			short, expire := context.WithTimeout(ctx, 150*time.Millisecond)
			defer expire()
			await(queue(short, "/expired"), context.DeadlineExceeded)
			require.Equal(t, int32(1), hits.Load())
			require.Equal(t, int64(1), stats.Opened())

			if mode == "release" {
				close(release)
				await(holder, nil)
				await(one, nil)
				await(two, nil)
				assert.Equal(t, int32(3), hits.Load())
				shutdown()
			} else {
				shutdown()
				await(holder, context.Canceled)
				await(one, context.Canceled)
				await(two, context.Canceled)
				assert.Equal(t, int32(1), hits.Load())
			}
			require.Eventually(t, func() bool {
				return stats.Closed() == 1 && active.Load().Context().Err() != nil
			}, 2*time.Second, 10*time.Millisecond)
			assert.Equal(t, int64(1), stats.Opened())
		})
	}
}

// TestProtocolCancelInFlight verifies cancellation after the server has read
// a POST body but before it replies. The operation must not be replayed.
func TestProtocolCancelInFlight(t *testing.T) {
	for _, version := range []goyla.HTTPVersion{goyla.HTTP2, goyla.HTTP3} {
		t.Run(fmt.Sprintf("HTTP%d", version), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var hits atomic.Int32
			base, der := protocolServer(t, version, func(_ http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, "Alp", string(body))
				cancel()
				<-r.Context().Done()
			})
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{HTTPVersion: version})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			got, status, err := c.Post("/", []byte("Alp"))
			require.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, got)
			assert.Equal(t, -1, status)
			assert.Equal(t, int32(1), hits.Load())
		})
	}
}
