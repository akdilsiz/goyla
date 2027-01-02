package goyla

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/valyala/fasthttp"
)

// TestHTTP3DetachedTransport checks reachability, not heap fluctuations.
// A canceled dial or established connection has its own owner registration;
// an unused transport must not stay rooted in the constructor context.
func TestHTTP3DetachedTransport(t *testing.T) {
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	ref := func() weak.Pointer[http3.Transport] {
		c := &client[Response]{headers: make(http.Header), pool: &protocolPool{owner: owner, version: HTTP3}}
		c.init(Options{})
		tr, ok := c.newProtocolTransport().(*http3.Transport)
		if !ok {
			t.Fatal("expected HTTP/3 transport")
		}
		return weak.Make(tr)
	}()
	runtime.GC()
	runtime.GC()
	if ref.Value() != nil {
		t.Error("idle detached transport is retained by the live owner")
	}
	runtime.KeepAlive(owner)
}

// TestQUICDialBoundaries checks failures before a UDP handshake can begin.
// A live caller cannot revive a transport whose owner has already stopped.
func TestQUICDialBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, NextProtos: []string{http3.NextProtoH3}}
	opts := &quic.Config{HandshakeIdleTimeout: time.Second}
	var addrErr *net.AddrError
	if conn, err := dialQUICAddr(ctx, "127.0.0.1", cfg, opts); !errors.As(err, &addrErr) || conn != nil {
		t.Errorf("missing port: got %T, want address error without a connection", err)
	}
	unexpected := func(context.Context, net.IPAddr) (*quic.Conn, error) {
		t.Fatal("dial started without a usable address or live context")
		return nil, context.Canceled
	}
	if conn, err := dialQUICIPs(ctx, nil, time.Second, unexpected); err == nil || conn != nil {
		t.Error("an empty DNS answer must not produce a connection")
	}

	stopped, stop := context.WithCancel(ctx)
	stop()
	ips := []net.IPAddr{{IP: net.IPv6loopback}, {IP: net.IPv4(127, 0, 0, 1)}}
	for n := 1; n <= len(ips); n++ {
		conn, err := dialQUICIPs(stopped, ips[:n], time.Second, unexpected)
		if !errors.Is(err, context.Canceled) || conn != nil {
			t.Errorf("canceled dial with %d addresses: got %v, want cancellation", n, err)
		}
	}
	c := &client[Response]{headers: make(http.Header), pool: &protocolPool{owner: stopped, version: HTTP3}}
	c.init(Options{})
	tr, ok := c.newProtocolTransport().(*http3.Transport)
	if !ok {
		t.Fatal("expected HTTP/3 transport")
	}
	conn, err := tr.Dial(ctx, "127.0.0.1:443", cfg, opts)
	if !errors.Is(err, context.Canceled) || conn != nil {
		t.Errorf("dial after owner shutdown: got %v, want cancellation", err)
	}
}

// responseProbe models a transport that returns headers immediately before
// cancellation or returns an unexpected protocol. It also owns the test body.
type responseProbe struct {
	major                int
	onReply              func()
	calls, reads, closes int
}

// RoundTrip returns a body even when the caller cancels at header arrival.
func (p *responseProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	p.calls++
	if req.Body != nil {
		if err := req.Body.Close(); err != nil {
			return nil, err
		}
	}
	if p.onReply != nil {
		p.onReply()
	}
	return &http.Response{ProtoMajor: p.major, StatusCode: http.StatusOK, Body: p, ContentLength: 1}, nil
}

// Read records any attempt to consume an unaccepted response.
func (p *responseProbe) Read([]byte) (int, error) {
	p.reads++
	return 0, io.EOF
}

// Close records whether the transport's response was released exactly once.
func (p *responseProbe) Close() error {
	p.closes++
	return nil
}

// TestMultiplexedResponseOwnership checks boundaries that a conforming
// network peer cannot force deterministically through the public API.
func TestMultiplexedResponseOwnership(t *testing.T) {
	for _, mode := range []string{"wrong-origin", "wrong-protocol", "cancel-at-headers"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("caller stopped at response headers")
			base := &url.URL{Scheme: "https", Host: "127.0.0.1:443"}
			pool := &protocolPool{owner: ctx, version: HTTP3}
			c := &client[Response]{ctx: ctx, headers: make(http.Header), pool: pool, _url: base}
			c.init(Options{})
			probe := &responseProbe{major: 3}
			pool.once.Do(func() { pool.rt = probe })
			var req fasthttp.Request
			req.Header.SetMethod(http.MethodGet)
			req.SetRequestURI(base.String() + "/data")
			want := 1
			switch mode {
			case "wrong-origin":
				req.SetRequestURI("https://127.0.0.1:444/data")
				want = 0
			case "wrong-protocol":
				probe.major = 2
			case "cancel-at-headers":
				probe.onReply = func() { cancel(cause) }
			}
			var resp fasthttp.Response
			err := c.sendMultiplexed(&req, &resp)
			if err == nil || (mode == "cancel-at-headers" && !errors.Is(err, cause)) {
				t.Fatalf("unexpected response acceptance or cause: %v", err)
			}
			if probe.calls != want || probe.reads != 0 || probe.closes != want || resp.IsBodyStream() {
				t.Errorf("calls/reads/closes = %d/%d/%d, want %d/0/%d and no attached body", probe.calls, probe.reads, probe.closes, want, want)
			}
			pool.idleMu.Lock()
			defer pool.idleMu.Unlock()
			if pool.idleTimer != nil {
				pool.idleTimer.Stop()
			}
			if pool.active != 0 {
				t.Errorf("rejected response left %d active requests", pool.active)
			}
		})
	}
}

// TestQUICAddressSelection maps two resolved candidates to separate IPv4
// loopback ports, so even an IPv4-only runner must exercise both attempts.
// The public HTTP/3 suite separately tests actual IPv6 sockets.
func TestQUICAddressSelection(t *testing.T) {
	tcp := httptest.NewTLSServer(http.NotFoundHandler())
	roots := x509.NewCertPool()
	roots.AddCert(tcp.Certificate())
	server := &tls.Config{Certificates: tcp.TLS.Certificates, MinVersion: tls.VersionTLS13, NextProtos: []string{http3.NextProtoH3}}
	tcp.Close()
	ln, err := quic.ListenAddr("127.0.0.1:0", server, &quic.Config{MaxIdleTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() }) // No active application streams.
	silent, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = silent.Close() }) // The silent peer never reads.
	v6, v4 := net.IPAddr{IP: net.IPv6loopback}, net.IPAddr{IP: net.IPv4(127, 0, 0, 1)}
	cfg := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13, NextProtos: []string{http3.NextProtoH3}}
	opts := &quic.Config{HandshakeIdleTimeout: 3 * time.Second}
	dial := func(ctx context.Context, ip net.IPAddr, config *tls.Config) (*quic.Conn, error) {
		if ip.IP.Equal(v6.IP) {
			return quic.DialAddr(ctx, silent.LocalAddr().String(), config, opts)
		}
		return quic.DialAddr(ctx, ln.Addr().String(), config, opts)
	}
	t.Run("unresponsive-first", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		var attempts []string
		conn, err := dialQUICIPs(ctx, []net.IPAddr{v6, v4}, opts.HandshakeIdleTimeout, func(attempt context.Context, ip net.IPAddr) (*quic.Conn, error) {
			attempts = append(attempts, ip.String())
			return dial(attempt, ip, cfg)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.CloseWithError(0, "") }() // Test handshake only.
		if len(attempts) != 2 || attempts[0] != v6.String() || attempts[1] != v4.String() {
			t.Fatal("expected the silent candidate followed by the responding candidate")
		}
		if conn.RemoteAddr().String() != ln.Addr().String() {
			t.Error("did not select the responding address")
		}
		peer, err := ln.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = peer.CloseWithError(0, "") // No application data to flush.
	})
	t.Run("trust-failure-is-terminal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		untrusted := cfg.Clone()
		untrusted.RootCAs = x509.NewCertPool()
		_, err := dialQUICIPs(ctx, []net.IPAddr{v4, v6}, opts.HandshakeIdleTimeout, func(attempt context.Context, ip net.IPAddr) (*quic.Conn, error) {
			if !ip.IP.Equal(v4.IP) {
				t.Fatal("trust failure must not advance to the other address")
			}
			return dial(attempt, ip, untrusted)
		})
		var unknown x509.UnknownAuthorityError
		if !errors.As(err, &unknown) {
			t.Errorf("expected untrusted peer error, got %T", err)
		}
	})
}

// TestConnectUDPPacketContract exercises the private net.PacketConn with a
// real capsule stream. The proxy echoes a fixed exchange and never dials out.
func TestConnectUDPPacketContract(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tcp := httptest.NewTLSServer(http.NotFoundHandler())
	roots := x509.NewCertPool()
	roots.AddCert(tcp.Certificate())
	serverTLS := &tls.Config{Certificates: tcp.TLS.Certificates, MinVersion: tls.VersionTLS13}
	tcp.Close()
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http3.Server{
		TLSConfig: serverTLS, IdleTimeout: 3 * time.Second, ReadHeaderTimeout: 2 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Proto != "connect-udp" || r.URL.Path != "/.well-known/masque/udp/127.0.0.1/443/" {
				t.Error("unexpected tunnel destination")
				return
			}
			w.Header().Set(http3.CapsuleProtocolHeader, "?1")
			w.WriteHeader(http.StatusOK)
			controller := http.NewResponseController(w)
			if err := controller.Flush(); err != nil {
				t.Error(err)
				return
			}
			// Type 0, length 4, context 0, then the three payload bytes.
			var packet [6]byte
			if _, err := io.ReadFull(r.Body, packet[:]); err != nil {
				t.Error(err)
				return
			}
			if packet != [6]byte{0, 4, 0, 1, 2, 3} {
				t.Error("unexpected capsule framing or destination")
				return
			}
			// The first reply is one byte too long. The next must survive intact.
			if _, err := w.Write([]byte{0, 5, 0, 4, 5, 6, 7, 0, 4, 0, 8, 9, 10}); err != nil {
				t.Error(err)
				return
			}
			if err := controller.Flush(); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		}),
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(udp) }()
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
		_ = udp.Close() // Unblock the caller-owned socket after Serve stops.
		select {
		case err := <-done:
			if !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				t.Errorf("unexpected relay exit: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("relay did not stop")
		}
	})
	cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13, NextProtos: []string{http3.NextProtoH3}}
	proxy, err := quic.DialAddr(ctx, udp.LocalAddr().String(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := &connectUDPPackets{
		proxy: proxy, target: tunnelTarget("127.0.0.1:443"),
		packets: make(chan []byte, 1), readDone: make(chan struct{}),
	}
	defer func() { _ = p.Close() }()                         // Release the test connection on all paths.
	stop := context.AfterFunc(ctx, func() { _ = p.Close() }) // Bound blocked reads.
	defer stop()
	if err := p.open(ctx, udp.LocalAddr().String(), "127.0.0.1", "443"); err != nil {
		t.Fatal(err)
	}
	var packets net.PacketConn = p
	if err := packets.SetDeadline(time.Now().Add(time.Minute)); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("future read deadline: got %v, want unsupported", err)
	}
	if err := packets.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := packets.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := packets.WriteTo([]byte{99}, tunnelTarget("127.0.0.1:444")); err == nil || n != 0 {
		t.Fatalf("write to another port: got (%d, %v), want rejection", n, err)
	}
	// When a writer owns the stream, drain must not queue FIN ahead of it.
	p.writeMu.Lock()
	drained := make(chan struct{})
	go func() {
		p.drain(ctx)
		close(drained)
	}()
	select {
	case <-drained:
		p.writeMu.Unlock()
	case <-ctx.Done():
		p.writeMu.Unlock()
		t.Fatal("retirement waited on a busy capsule writer")
	}
	if n, err := packets.WriteTo([]byte{1, 2, 3}, p.target); err != nil || n != 3 {
		t.Fatalf("valid packet after rejected destination: got (%d, %v)", n, err)
	}
	var buf [3]byte
	n, src, err := packets.ReadFrom(buf[:])
	if err != nil {
		t.Fatal(err)
	}
	if n != len(buf) || buf != [3]byte{8, 9, 10} || src.Network() != "udp" || src.String() != "127.0.0.1:443" {
		t.Error("truncated packet or incorrect source address")
	}
	if err := packets.SetReadDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := packets.ReadFrom(buf[:]); !errors.Is(err, net.ErrClosed) {
		t.Errorf("terminal read: got %v, want closed", err)
	}
	if proxy.Context().Err() != nil {
		t.Error("interrupting the packet reader closed the outer connection")
	}
}
