package goyla

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"golang.org/x/net/dns/dnsmessage"
)

// proxyResolver answers only the test proxy's A queries. Override Dial on a
// private Go resolver so neither the system resolver nor other tests are changed.
func proxyResolver(t *testing.T, answer func() (dnsmessage.RCode, bool)) *net.Resolver {
	t.Helper()
	server, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	t.Cleanup(func() {
		_ = server.Close() // Interrupt ReadFrom before waiting for the responder.
		<-finished
	})
	go func() {
		defer close(finished)
		var packet [1500]byte
		for {
			n, addr, err := server.ReadFrom(packet[:])
			if err != nil {
				return
			}
			var query dnsmessage.Message
			if err := query.Unpack(packet[:n]); err != nil || len(query.Questions) != 1 {
				t.Error("expected one DNS question")
				return
			}
			q := query.Questions[0]
			if q.Name.String() != "proxy.test." || q.Type != dnsmessage.TypeA {
				t.Error("unexpected DNS question")
				return
			}
			code, resolved := answer()
			response := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: query.ID, Response: true, Authoritative: true, RecursionAvailable: true, RCode: code},
				Questions: query.Questions,
			}
			if resolved {
				response.Answers = []dnsmessage.Resource{{
					Header: dnsmessage.ResourceHeader{Name: q.Name, Class: dnsmessage.ClassINET, Type: dnsmessage.TypeA},
					Body:   &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}},
				}}
			}
			data, err := response.Pack()
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := server.WriteTo(data, addr); err != nil {
				return
			}
		}
	}()
	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "udp4", server.LocalAddr().String())
		},
	}
}

// TestProxyDNSReconnect exercises real DNS packets and the WebSocket retry
// loop. Count dial attempts separately from the resolver's internal retries.
func TestProxyDNSReconnect(t *testing.T) {
	for _, tc := range []struct {
		name             string
		code             dnsmessage.RCode
		resolve, recover bool
	}{
		{name: "SERVFAIL then A", code: dnsmessage.RCodeServerFailure, recover: true},
		{name: "NXDOMAIN", code: dnsmessage.RCodeNameError},
		{name: "NODATA", code: dnsmessage.RCodeSuccess},
		{name: "REFUSED", code: dnsmessage.RCodeRefused},
		{name: "A then CONNECT denied", code: dnsmessage.RCodeSuccess, resolve: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var queries, attempts, contacted atomic.Int32
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodConnect || r.Host != "127.0.0.1:2" {
					t.Error("expected only a CONNECT to the test destination")
				}
				contacted.Add(1)
				w.WriteHeader(http.StatusProxyAuthRequired)
			}))
			t.Cleanup(proxy.Close)
			_, port, err := net.SplitHostPort(proxy.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			resolver := proxyResolver(t, func() (dnsmessage.RCode, bool) {
				queries.Add(1)
				if attempts.Load() > 1 {
					return dnsmessage.RCodeSuccess, true
				}
				return tc.code, tc.resolve
			})
			route := &proxyRoute{
				scheme: "http", network: "tcp4", address: net.JoinHostPort("proxy.test.", port),
				dialer: net.Dialer{Resolver: resolver, Timeout: time.Second}, connectTimeout: time.Second,
			}
			client := &client[Response]{proxy: route, headers: make(http.Header)}
			client.init(Options{})
			session := WebSocket{ctx: ctx}
			var delay time.Duration
			conn, err := session.reconnect(func() (*websocket.Conn, error) {
				attempts.Add(1)
				return client.dialSocket(ctx, "ws://127.0.0.1:2/events", 2*time.Second)
			}, &delay)
			if conn != nil {
				_ = conn.Close()
				t.Fatal("unexpected connection")
			}
			if err == nil || ctx.Err() != nil || queries.Load() == 0 || retrySocket(err) {
				t.Fatal("expected a terminal DNS result or a proxy refusal")
			}
			if strings.Contains(err.Error(), "proxy.test") {
				t.Fatal("proxy name exposed")
			}
			wantAttempts, wantContacts := int32(1), int32(0)
			if tc.recover {
				wantAttempts++
			}
			if tc.resolve || tc.recover {
				wantContacts++
			}
			if attempts.Load() != wantAttempts || contacted.Load() != wantContacts {
				t.Fatalf("got %d dials and %d CONNECTs, want %d and %d", attempts.Load(), contacted.Load(), wantAttempts, wantContacts)
			}
		})
	}
}
