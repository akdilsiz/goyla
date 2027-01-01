package goyla

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
)

// writeFaultConn injects a transport error without depending on TCP timing.
type writeFaultConn struct {
	net.Conn
	fault error
}

// Write forwards the initial handshake until a test arms the fault.
func (c *writeFaultConn) Write(data []byte) (int, error) {
	if c.fault != nil {
		return 0, c.fault
	}
	return c.Conn.Write(data)
}

// TestProxyNegotiationWriteErrors distinguishes a lost CONNECT write from a
// local refusal and verifies that a SOCKS greeting timeout reaches the caller.
func TestProxyNegotiationWriteErrors(t *testing.T) {
	for _, tc := range []struct {
		name, scheme string
		fault        error
		retry, timed bool
	}{
		{"broken pipe", "http", syscall.EPIPE, true, false},
		{"canceled", "http", context.Canceled, false, false},
		{"denied", "http", syscall.EACCES, false, false},
		{"SOCKS timeout", "socks5", os.ErrDeadlineExceeded, true, true},
		{"SOCKS refusal", "socks5h", syscall.EACCES, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			local, peer := net.Pipe()
			t.Cleanup(func() {
				// Neither end has buffered data to flush after the injected failure.
				_ = local.Close()
				_ = peer.Close()
			})
			route := proxyRoute{scheme: tc.scheme, network: "tcp4", address: "127.0.0.1:1080"}
			raw := &writeFaultConn{Conn: local, fault: tc.fault}
			conn, err := route.negotiate(ctx, raw, "127.0.0.1:443")
			if err == nil || conn != nil || ctx.Err() != nil {
				t.Fatal("expected negotiation failure before the context expired")
			}
			if errors.Is(err, context.DeadlineExceeded) != tc.timed || retrySocket(err) != tc.retry {
				t.Fatalf("unexpected timeout or retry classification: %v", err)
			}
		})
	}
}

// TestProxyBypassBoundaries checks the host and port before DNS resolution.
func TestProxyBypassBoundaries(t *testing.T) {
	rules, err := parseProxyRules([]string{" ", "*.example.test:443"})
	if err != nil {
		t.Fatal(err)
	}
	route := proxyRoute{bypass: rules}
	for _, tc := range []struct {
		address string
		want    bool
	}{
		{"API.Example.Test.:443", true},
		{"example.test:443", false},
		{"notexample.test:443", false},
		{"api.example.test:80", false},
		{"api.example.test", false},
		{"bad..example.test:443", false},
	} {
		if got := route.bypasses(tc.address); got != tc.want {
			t.Errorf("bypasses(%q) = %v, want %v", tc.address, got, tc.want)
		}
	}
}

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
