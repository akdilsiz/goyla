package test

import (
	"context"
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
	"github.com/fasthttp/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWebSocketRejectedUpgradeDeadline holds the error body open past the
// upgrade budget. Complete response headers decide the request: no third dial.
func TestWebSocketRejectedUpgradeDeadline(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var attempts atomic.Int32
			upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch attempts.Add(1) {
				case 1:
					conn, err := upgrader.Upgrade(w, r, nil)
					if assert.NoError(t, err) {
						_ = conn.Close()
					}
				case 2:
					w.WriteHeader(status)
					if !assert.NoError(t, http.NewResponseController(w).Flush()) {
						return
					}
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
					}
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			t.Cleanup(srv.Close)
			c, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(ctx, c, "/", goyla.WebSocketOptions{
				AutoReconnect: true, HandshakeTimeout: 200 * time.Millisecond,
			})
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			_, err = ws.ReadText()
			require.Error(t, err)
			assert.NotErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, int32(2), attempts.Load())
			assert.NoError(t, ctx.Err())
		})
	}
}

// TestWebSocketCancelBeforeTCP cancels at the dial boundary, not after the
// TCP handshake. Enabling stats, keepalive or bypass must not lose context.
func TestWebSocketCancelBeforeTCP(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opts   goyla.Options
		bypass bool
	}{
		{"default", goyla.Options{}, false},
		{"stats", goyla.Options{Stats: &goyla.ConnStats{}}, false},
		{"dial timeout", goyla.Options{DialTimeout: time.Second}, false},
		{"keep alive", goyla.Options{TCPKeepAlive: time.Second}, false},
		{"bypass", goyla.Options{}, true},
		{"bypass with stats", goyla.Options{Stats: &goyla.ConnStats{}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits, connected atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusBadRequest)
			}))
			t.Cleanup(srv.Close)
			if tc.bypass {
				u, err := url.Parse(srv.URL)
				require.NoError(t, err)
				tc.opts.Proxy = &goyla.ProxyOptions{URL: u, NoProxy: []string{"127.0.0.1"}}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			trace := &httptrace.ClientTrace{
				GetConn: func(string) { cancel() },
				GotConn: func(httptrace.GotConnInfo) { connected.Add(1) },
			}
			c, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, tc.opts)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(httptrace.WithClientTrace(ctx, trace), c, "/", goyla.WebSocketOptions{})
			require.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, ws)
			assert.Zero(t, connected.Load(), "TCP completed after cancellation")
			assert.Zero(t, hits.Load())
			if tc.opts.Stats != nil {
				assert.Zero(t, tc.opts.Stats.Opened())
				assert.Zero(t, tc.opts.Stats.ProxyOpened())
			}
		})
	}
}

// TestWebSocketUpgradeWithoutStatus checks the opposite of a slow rejection:
// when no status arrives the failed attempt may be retried, but only after
// a successful initial connection.
func TestWebSocketUpgradeWithoutStatus(t *testing.T) {
	for _, initial := range []bool{true, false} {
		name := "reconnect"
		if initial {
			name = "initial"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var attempts atomic.Int32
			upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := attempts.Add(1)
				if initial || n == 2 {
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
					}
					return
				}
				conn, err := upgrader.Upgrade(w, r, nil)
				if !assert.NoError(t, err) {
					return
				}
				defer func() { _ = conn.Close() }()
				if n == 1 {
					return
				}
				assert.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
				assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("Bilge")))
				_, _, _ = conn.ReadMessage()
			}))
			t.Cleanup(srv.Close)
			c, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(ctx, c, "/", goyla.WebSocketOptions{
				AutoReconnect: true, HandshakeTimeout: 200 * time.Millisecond,
			})
			if initial {
				require.Error(t, err)
				var timeout interface{ Timeout() bool }
				require.ErrorAs(t, err, &timeout)
				assert.True(t, timeout.Timeout())
				assert.Nil(t, ws)
				assert.Equal(t, int32(1), attempts.Load())
				return
			}
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			text, err := ws.ReadText()
			require.NoError(t, err)
			assert.Equal(t, "Bilge", text)
			assert.Equal(t, int32(3), attempts.Load())
		})
	}
}

// TestWebSocketDialContextPropagation cancels inside net.Dialer's connect
// callback. A duration-only dialer would never see the caller's trace.
func TestWebSocketDialContextPropagation(t *testing.T) {
	for _, mode := range []string{"direct", "bypass", "proxy"} {
		t.Run(mode, func(t *testing.T) {
			var requests, starts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.WriteHeader(http.StatusForbidden)
			}))
			t.Cleanup(srv.Close)
			stats := &goyla.ConnStats{}
			opts := goyla.Options{Stats: stats, DialTimeout: time.Second, TCPKeepAlive: time.Second}
			if mode != "direct" {
				u, err := url.Parse(srv.URL)
				require.NoError(t, err)
				opts.Proxy = &goyla.ProxyOptions{URL: u}
				if mode == "bypass" {
					opts.Proxy.NoProxy = []string{"*"}
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			trace := &httptrace.ClientTrace{ConnectStart: func(string, string) { starts.Add(1); cancel() }}
			base, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, opts)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(httptrace.WithClientTrace(ctx, trace), base.Copy(), "/", goyla.WebSocketOptions{})
			require.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, ws)
			assert.Equal(t, int32(1), starts.Load())
			assert.Zero(t, requests.Load())
			assert.Equal(t, stats.Opened(), stats.Closed())
			assert.Zero(t, stats.ProxyOpened())
		})
	}
}

// TestWebSocketProxyState makes recovery from invalid legacy settings explicit.
// Copies stay blocked until a valid replacement or WithoutProxy is selected.
func TestWebSocketProxyState(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var hits atomic.Int32
	srv := socketServer(t, func(conn *websocket.Conn) {
		hits.Add(1)
		assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("ready")))
		_, _, _ = conn.ReadMessage()
	})
	stats := &goyla.ConnStats{}
	base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, goyla.Options{Stats: stats, TCPKeepAlive: time.Second, DialTimeout: time.Second})
	require.NoError(t, err)
	blocked := base.Copy().WithProxy(nil)
	u, tunnels := startConnectProxy(t)
	proxied, err := goyla.WithProxyOptions(blocked, goyla.ProxyOptions{URL: u})
	require.NoError(t, err)
	direct, err := goyla.WithoutProxy(blocked)
	require.NoError(t, err)
	bypass, err := goyla.WithProxyOptions(blocked, goyla.ProxyOptions{URL: u, NoProxy: []string{"127.0.0.1"}})
	require.NoError(t, err)
	for _, invalid := range []goyla.Client{blocked, blocked.Copy(), proxied.Copy().WithProxy(nil).Copy()} {
		ws, err := goyla.DialWebSocket(ctx, invalid, "/", goyla.WebSocketOptions{AutoReconnect: true})
		require.Error(t, err)
		assert.Nil(t, ws)
	}
	assert.Zero(t, hits.Load())
	assert.Zero(t, tunnels.Load())
	for _, client := range []goyla.Client{direct, proxied, bypass, base} {
		ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{})
		require.NoError(t, err)
		data, err := ws.ReadText()
		require.NoError(t, ws.Close())
		require.NoError(t, err)
		assert.Equal(t, "ready", data)
	}
	assert.Equal(t, int32(4), hits.Load())
	assert.Equal(t, int32(1), tunnels.Load())
	assert.Equal(t, int64(4), stats.Opened())
	assert.Equal(t, stats.Opened(), stats.Closed())
	assert.Equal(t, int64(1), stats.ProxyOpened())
	assert.Equal(t, stats.ProxyOpened(), stats.ProxyClosed())
}

// TestWebSocketInitialRefusal checks a rejected first upgrade. A slow error
// body must not hide the rejection or override explicit caller cancellation.
func TestWebSocketInitialRefusal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{"body deadline", false},
		{"caller cancellation", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			caller, abort := context.WithCancel(ctx)
			defer abort()
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.WriteHeader(http.StatusForbidden)
				if !assert.NoError(t, http.NewResponseController(w).Flush()) {
					return
				}
				select {
				case <-r.Context().Done():
				case <-ctx.Done():
				}
			}))
			t.Cleanup(srv.Close)
			var received atomic.Bool
			trace := &httptrace.ClientTrace{GotFirstResponseByte: func() {
				received.Store(true)
				if tc.cancel {
					abort()
				}
			}}
			c, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(httptrace.WithClientTrace(caller, trace), c, "/", goyla.WebSocketOptions{
				AutoReconnect: true, HandshakeTimeout: 500 * time.Millisecond,
			})
			require.Error(t, err)
			assert.Nil(t, ws)
			assert.True(t, received.Load())
			assert.Equal(t, int32(1), attempts.Load())
			if tc.cancel {
				assert.ErrorIs(t, err, context.Canceled)
			} else {
				assert.NotErrorIs(t, err, context.DeadlineExceeded)
				assert.ErrorContains(t, err, "HTTP 403")
			}
			assert.NoError(t, ctx.Err())
		})
	}
}

// TestWebSocketDirectBudget uses an already exhausted TCP budget to verify
// that direct and bypass routes honor DialTimeout independently of the much
// longer handshake budget. No assertion depends on elapsed wall time.
func TestWebSocketDirectBudget(t *testing.T) {
	for _, mode := range []string{"direct", "bypass"} {
		t.Run(mode, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusBadRequest)
			}))
			t.Cleanup(srv.Close)
			opts := goyla.Options{DialTimeout: time.Nanosecond, Stats: &goyla.ConnStats{}}
			if mode == "bypass" {
				u, err := url.Parse(srv.URL)
				require.NoError(t, err)
				opts.Proxy = &goyla.ProxyOptions{URL: u, NoProxy: []string{"127.0.0.1"}}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, opts)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(ctx, base.Copy(), "/", goyla.WebSocketOptions{HandshakeTimeout: time.Second})
			var timeout net.Error
			require.ErrorAs(t, err, &timeout)
			assert.True(t, timeout.Timeout())
			assert.Nil(t, ws)
			assert.NoError(t, ctx.Err())
			assert.Zero(t, hits.Load())
			assert.Zero(t, opts.Stats.Opened())
		})
	}
}

// TestWebSocketCONNECTRecovery verifies a real upgrade through a proxy, a
// dropped tunnel, then either a fresh tunnel or a terminal proxy response.
// The proxy may forward only to this test's own loopback server.
func TestWebSocketCONNECTRecovery(t *testing.T) {
	for _, tc := range []struct {
		name         string
		response     string
		reset, retry bool
	}{
		{name: "no response", retry: true},
		{name: "connection reset", reset: true, retry: true},
		{name: "partial response", response: "HTTP/1.1 407 Proxy Authentication Required\r\n"},
		{name: "invalid response", response: "bad synthetic detail\r\n\r\n"},
		{name: "rejected", response: "HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"},
		{name: "unavailable", response: "HTTP/1.1 503 Service Unavailable\r\n\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var connects, upgrades atomic.Int32
			target := socketServer(t, func(conn *websocket.Conn) {
				if upgrades.Add(1) == 1 {
					return
				}
				assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("ready")))
				_, _, _ = conn.ReadMessage()
			})
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodConnect || r.Host != target.Listener.Addr().String() {
					t.Error("unexpected CONNECT target")
					w.WriteHeader(http.StatusForbidden)
					return
				}
				n := connects.Add(1)
				raw, rw, err := http.NewResponseController(w).Hijack()
				if !assert.NoError(t, err) {
					return
				}
				defer func() { _ = raw.Close() }()
				deadline, _ := ctx.Deadline()
				if !assert.NoError(t, raw.SetDeadline(deadline)) {
					return
				}
				if n == 2 {
					if tc.reset {
						tcp, ok := raw.(*net.TCPConn)
						if !assert.True(t, ok) {
							return
						}
						assert.NoError(t, tcp.SetLinger(0))
					}
					if tc.response != "" {
						_, err = io.WriteString(raw, tc.response)
						assert.NoError(t, err)
					}
					return
				}
				upstream, err := (&net.Dialer{}).DialContext(ctx, "tcp", target.Listener.Addr().String())
				if !assert.NoError(t, err) {
					return
				}
				defer func() { _ = upstream.Close() }()
				if !assert.NoError(t, upstream.SetDeadline(deadline)) {
					return
				}
				if _, err = io.WriteString(raw, "HTTP/1.1 200 OK\r\n\r\n"); !assert.NoError(t, err) {
					return
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _ = io.Copy(upstream, rw.Reader)
					_ = upstream.Close()
				}()
				_, _ = io.Copy(raw, upstream)
				_ = raw.Close()
				<-done
			}))
			t.Cleanup(proxy.Close)
			u, err := url.Parse(proxy.URL)
			require.NoError(t, err)
			stats := &goyla.ConnStats{}
			base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, target.URL, goyla.Options{Stats: stats, Proxy: &goyla.ProxyOptions{URL: u}})
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(ctx, base, "/events", goyla.WebSocketOptions{AutoReconnect: true})
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			text, err := ws.ReadText()
			wantConnections := int32(1)
			if tc.retry {
				require.NoError(t, err)
				assert.Equal(t, "ready", text)
				wantConnections++
			} else {
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "synthetic detail")
			}
			require.NoError(t, ws.Close())
			assert.NoError(t, ctx.Err())
			assert.Equal(t, wantConnections+1, connects.Load())
			assert.Equal(t, wantConnections, upgrades.Load())
			assert.Equal(t, int64(wantConnections), stats.ProxyOpened())
			assert.Equal(t, stats.ProxyOpened(), stats.ProxyClosed())
			assert.Equal(t, stats.ProxyOpened(), stats.Opened())
		})
	}
}

// TestWebSocketProxyFirstDial never retries the initial dial, even if the
// cause would be retryable for a previously established session.
func TestWebSocketProxyFirstDial(t *testing.T) {
	for _, mode := range []string{"refused", "deadline", "EOF"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var direct, attempts atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { direct.Add(1); w.WriteHeader(http.StatusForbidden) }))
			t.Cleanup(target.Close)
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _, err := http.NewResponseController(w).Hijack()
				if assert.NoError(t, err) {
					_ = raw.Close()
				}
			}))
			t.Cleanup(proxy.Close)
			u, err := url.Parse(proxy.URL)
			require.NoError(t, err)
			opts := goyla.ProxyOptions{URL: u}
			switch mode {
			case "refused":
				proxy.Close()
			case "deadline":
				opts.DialTimeout = time.Nanosecond
			}
			trace := &httptrace.ClientTrace{GetConn: func(string) { attempts.Add(1) }}
			client, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, target.URL, goyla.Options{Proxy: &opts})
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(httptrace.WithClientTrace(ctx, trace), client, "/", goyla.WebSocketOptions{AutoReconnect: true})
			require.Error(t, err)
			assert.Nil(t, ws)
			assert.NotContains(t, err.Error(), u.Host)
			if mode == "deadline" {
				assert.ErrorIs(t, err, context.DeadlineExceeded)
			}
			assert.Equal(t, int32(1), attempts.Load())
			assert.Zero(t, direct.Load())
			assert.NoError(t, ctx.Err())
		})
	}
}

// TestWebSocketTunnelHandshake checks the upgrade boundary independently
// of a successful CONNECT. A peer-selected, unrequested protocol must not
// start another connection. No reserved handshake header may be inherited.
func TestWebSocketTunnelHandshake(t *testing.T) {
	const protocolHeader = "Sec-WebSocket-Protocol"
	for _, phase := range []string{"initial", "reconnect"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var attempts atomic.Int32
			upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Empty(t, r.Header.Get(protocolHeader))
				n := attempts.Add(1)
				response := make(http.Header)
				if phase == "initial" || n > 1 {
					response.Set(protocolHeader, "unrequested")
				}
				conn, err := upgrader.Upgrade(w, r, response)
				if assert.NoError(t, err) {
					_ = conn.Close()
				}
			}))
			t.Cleanup(srv.Close)
			proxy, tunnels := startConnectProxy(t)
			base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			client := base.WithProxy(proxy).AddRequestHeader(protocolHeader, "reserved")
			ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{AutoReconnect: true})
			want := int32(1)
			if phase == "reconnect" {
				require.NoError(t, err)
				_, err = ws.ReadText()
				require.NoError(t, ws.Close())
				want++
			} else {
				assert.Nil(t, ws)
			}
			require.Error(t, err)
			assert.NoError(t, ctx.Err())
			assert.Equal(t, want, attempts.Load())
			assert.Equal(t, want, tunnels.Load())
		})
	}
}

// TestWebSocketInvalidTunnelTarget rejects an invalid path or destination
// port before trying a proxy. The target must never be reached directly.
func TestWebSocketInvalidTunnelTarget(t *testing.T) {
	var hits atomic.Int32
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(peer.Close)
	proxy, err := url.Parse(peer.URL)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for _, tc := range []struct{ endpoint, path string }{
		{peer.URL, "/bad%zz"},
		{"/relative", "/events"},
		{"http://127.0.0.1:70000", "/"},
		{"http://127.0.0.1:0", "/"},
	} {
		c, err := goyla.NewClient(ctx, testLogger{}, false, tc.endpoint)
		require.NoError(t, err)
		ws, err := goyla.DialWebSocket(ctx, c.WithProxy(proxy), tc.path, goyla.WebSocketOptions{AutoReconnect: true})
		require.Error(t, err)
		assert.Nil(t, ws)
		assert.Zero(t, hits.Load())
	}
}
