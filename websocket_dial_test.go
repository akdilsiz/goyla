package goyla

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
)

// TestProxyDialRetryClassification injects TCP errors before connect. A
// local synthetic address is never contacted and no dial details may leak.
func TestProxyDialRetryClassification(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		retry bool
	}{
		{"timeout", syscall.ETIMEDOUT, true},
		{"refused", syscall.ECONNREFUSED, true},
		{"reset", syscall.ECONNRESET, true},
		{"unreachable", syscall.ENETUNREACH, true},
		{"host unreachable", syscall.EHOSTUNREACH, true},
		{"aborted", syscall.ECONNABORTED, true},
		{"temporary DNS", &net.DNSError{Err: "synthetic detail", IsTemporary: true}, true},
		{"DNS timeout", &net.DNSError{IsTimeout: true}, true},
		{"permanent DNS", &net.DNSError{Err: "synthetic detail"}, false},
		{"name missing", &net.DNSError{IsNotFound: true}, false},
		{"missing overrides temporary", &net.DNSError{IsNotFound: true, IsTemporary: true}, false},
		{"canceled DNS", &net.DNSError{IsTemporary: true, UnwrapErr: context.Canceled}, false},
		{"WinSock network unreachable", syscall.Errno(10051), runtime.GOOS == "windows"},
		{"WinSock aborted", syscall.Errno(10053), runtime.GOOS == "windows"},
		{"WinSock reset", syscall.Errno(10054), runtime.GOOS == "windows"},
		{"WinSock timeout", syscall.Errno(10060), runtime.GOOS == "windows"},
		{"WinSock refused", syscall.Errno(10061), runtime.GOOS == "windows"},
		{"WinSock host unreachable", syscall.Errno(10065), runtime.GOOS == "windows"},
		{"WinSock denied", syscall.Errno(10013), false},
		{"denied", syscall.EACCES, false},
		{"other", errors.New("synthetic detail"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			route := proxyRoute{network: "tcp4", address: "127.0.0.1:1", dialer: net.Dialer{
				ControlContext: func(context.Context, string, string, syscall.RawConn) error { return tc.cause },
			}}
			conn, err := route.connect(ctx, "127.0.0.1:2", time.Second)
			if err == nil || conn != nil {
				t.Fatal("expected a failed proxy connection")
			}
			if strings.Contains(err.Error(), "127.0.0.1") || strings.Contains(err.Error(), "synthetic detail") {
				t.Fatal("raw proxy error exposed")
			}
			if got := retrySocket(err); got != tc.retry {
				t.Errorf("retrySocket(%s) = %v, want %v", tc.name, got, tc.retry)
			}
		})
	}
}

// TestReconnectProxyTCPThenRefusal checks the path from the actual socket
// dialer to the retry loop. A temporary TCP error can trigger another dial;
// an HTTP rejection from the responding proxy must stop it immediately.
func TestReconnectProxyTCPThenRefusal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	var dials, tunnels atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			t.Error("expected CONNECT")
		}
		tunnels.Add(1)
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	t.Cleanup(proxy.Close)
	route := &proxyRoute{
		scheme: "http", network: "tcp4", address: proxy.Listener.Addr().String(),
		connectTimeout: time.Second,
	}
	route.dialer.ControlContext = func(context.Context, string, string, syscall.RawConn) error {
		if dials.Add(1) == 1 {
			return syscall.ECONNREFUSED
		}
		return nil
	}
	c := &client[Response]{proxy: route, headers: make(http.Header)}
	c.init(Options{})
	s := WebSocket{ctx: ctx}
	var delay time.Duration
	conn, err := s.reconnect(func() (*websocket.Conn, error) {
		return c.dialSocket(ctx, "ws://"+proxy.Listener.Addr().String()+"/events", time.Second)
	}, &delay)
	if conn != nil {
		_ = conn.Close()
		t.Fatal("unexpected upgrade after proxy refusal")
	}
	if err == nil || retrySocket(err) || ctx.Err() != nil {
		t.Fatal("expected a terminal proxy rejection before the session deadline")
	}
	if dials.Load() != 2 || tunnels.Load() != 1 {
		t.Errorf("got %d dials and %d tunnels, want 2 and 1", dials.Load(), tunnels.Load())
	}
}

// TestProxyConnectResponseBoundary uses only a loopback HTTP proxy. A lost
// connection with no response can be retried. A malformed or rejected
// response must not be turned into a connection retry.
func TestProxyConnectResponseBoundary(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply string
		reset bool
		retry bool
	}{
		{name: "eof", retry: true},
		{name: "reset", reset: true, retry: true},
		{name: "incomplete status", reply: "HTTP/1."},
		{name: "partial refusal", reply: "HTTP/1.1 407 Proxy Authentication Required\r\n"},
		{name: "malformed", reply: "invalid synthetic detail\r\n\r\n"},
		{name: "auth required", reply: "HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"},
		{name: "service unavailable", reply: "HTTP/1.1 503 Service Unavailable\r\n\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != http.MethodConnect {
					t.Error("expected CONNECT")
					return
				}
				raw, _, err := http.NewResponseController(w).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = raw.Close() }()
				if tc.reset {
					tcp, ok := raw.(*net.TCPConn)
					if !ok {
						t.Error("expected TCP connection")
						return
					}
					if err := tcp.SetLinger(0); err != nil {
						t.Error(err)
					}
				}
				if tc.reply != "" {
					if _, err := raw.Write([]byte(tc.reply)); err != nil {
						t.Error(err)
					}
				}
			}))
			t.Cleanup(srv.Close)
			route := proxyRoute{scheme: "http", network: "tcp4", address: srv.Listener.Addr().String(), connectTimeout: time.Second}
			conn, err := route.connect(ctx, "127.0.0.1:2", 2*time.Second)
			if conn != nil {
				_ = conn.Close()
				t.Fatal("unexpected tunnel")
			}
			if err == nil || requests.Load() != 1 || ctx.Err() != nil {
				t.Fatal("did not observe a single failed CONNECT")
			}
			if strings.Contains(err.Error(), "synthetic detail") {
				t.Fatal("proxy data in error")
			}
			if got := retrySocket(err); got != tc.retry {
				t.Errorf("retry after %s: got %t, want %t", tc.name, got, tc.retry)
			}
		})
	}
}

// TestWinSockRetryCodes checks the native code table even on non-Windows
// builders. TestProxyDialRetryClassification checks the platform gate.
func TestWinSockRetryCodes(t *testing.T) {
	for _, tc := range []struct {
		code syscall.Errno
		want bool
	}{
		{10051, true}, {10053, true}, {10054, true}, {10060, true}, {10061, true}, {10065, true},
		{10013, false}, {10022, false}, {10047, false}, {11001, false}, {0, false},
	} {
		if got := retryWinsock(tc.code); got != tc.want {
			t.Errorf("retryWinsock(%d) = %t, want %t", tc.code, got, tc.want)
		}
	}
}
