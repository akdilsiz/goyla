package goyla

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/quicvarint"
)

// ConnectUDPOptions selects an HTTP/3 proxy using the default RFC 9298
// template. It never consults proxy environment variables or bypass rules.
type ConnectUDPOptions struct {
	// URL is the HTTPS proxy authority, without user information or a path.
	URL *url.URL
	// TLSConfig applies only to the proxy. Nil uses normal system trust.
	// The proxy hostname must match the URL. Configure origin trust separately.
	TLSConfig *tls.Config
	// CapsuleOnly disables HTTP Datagram negotiation on the proxy connection.
	// Both directions use DATAGRAM capsules on the CONNECT stream. The zero
	// value prefers HTTP Datagrams when supported by the proxy.
	CapsuleOnly bool
}

// WithConnectUDP returns a separately pooled HTTP/3 client copy. It validates
// the proxy now and opens a tunnel on first use. The proxy resolves the target;
// the client still verifies its TLS identity and optional fingerprint. There
// is no direct fallback. Use WithoutProxy to explicitly remove the route.
func WithConnectUDP[T any](c TypedClient[T], opts ConnectUDPOptions) (TypedClient[T], error) {
	base, ok := c.(*client[T])
	if !ok || base == nil || base.pool == nil || base.pool.version != HTTP3 {
		return nil, errors.New("goyla: CONNECT-UDP requires an HTTP/3 client")
	}
	if opts.URL == nil || opts.URL.Scheme != "https" || opts.URL.User != nil {
		return nil, errors.New("goyla: CONNECT-UDP requires an HTTPS proxy authority without user information")
	}
	route, err := newProxyRoute(base._url, ProxyOptions{URL: opts.URL, TLSConfig: opts.TLSConfig})
	if err != nil {
		return nil, err
	}
	host, _, err := net.SplitHostPort(route.address)
	if err != nil || !strings.EqualFold(route.tlsConfig.ServerName, host) {
		return nil, errors.New("goyla: CONNECT-UDP proxy name must match its authority")
	}
	cfg := route.tlsConfig
	if cfg.MinVersion > tls.VersionTLS13 || (cfg.MaxVersion != 0 && cfg.MaxVersion < tls.VersionTLS13) {
		return nil, errors.New("goyla: CONNECT-UDP requires TLS 1.3")
	}
	cfg.MinVersion = tls.VersionTLS13
	cfg.NextProtos = []string{http3.NextProtoH3}
	route.capsuleOnly = opts.CapsuleOnly

	r := base.copy()
	r.ownClient()
	r.proxyErr = nil
	r.pool.connectUDP = route
	return r, nil
}

// dialQUICAddr resolves only the next hop with the dial context. TLS still
// authenticates the original hostname, not the address returned by DNS.
func dialQUICAddr(ctx context.Context, addr string, cfg *tls.Config, opts *quic.Config) (*quic.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	return dialQUICIPs(ctx, ips, opts.HandshakeIdleTimeout, func(attempt context.Context, ip net.IPAddr) (*quic.Conn, error) {
		return quic.DialAddr(attempt, net.JoinHostPort(ip.String(), port), cfg, opts)
	})
}

// dialQUICIPs shares the original deadline across resolved next hops. The
// caller owns the port and TLS identity, which stay fixed across attempts.
func dialQUICIPs(ctx context.Context, ips []net.IPAddr, timeout time.Duration, dial func(context.Context, net.IPAddr) (*quic.Conn, error)) (*quic.Conn, error) {
	if len(ips) == 0 {
		return nil, errors.New("goyla: no QUIC destination address")
	}
	deadline, bounded := ctx.Deadline()
	for len(ips) > 1 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// A silent address must leave time for the rest. Unused time stays
		// in the original budget, including for the inner tunnel handshake.
		budget := timeout
		if bounded {
			budget = time.Until(deadline) / time.Duration(len(ips))
		}
		attempt, cancel := context.WithTimeout(ctx, budget)
		conn, err := dial(attempt, ips[0])
		expired := errors.Is(attempt.Err(), context.DeadlineExceeded)
		cancel()
		if err == nil {
			return conn, nil
		}
		// Never mask TLS, pin, ALPN or QUIC protocol errors with another IP.
		var transport *quic.TransportError
		if errors.As(err, &transport) {
			return nil, err
		}
		var op *net.OpError
		var idle *quic.IdleTimeoutError
		var handshake *quic.HandshakeTimeoutError
		attemptExpired := expired && errors.Is(err, context.DeadlineExceeded)
		timedOut := attemptExpired || errors.As(err, &idle) || errors.As(err, &handshake)
		if timedOut || (errors.As(err, &op) && retryProxyTransport(op)) {
			ips = ips[1:]
			continue
		}
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return dial(ctx, ips[0])
}

// dialConnectUDP binds one outer connection to one origin QUIC connection.
// The setup budget must interrupt both SETTINGS and response header waits,
// but must not tear down the tunnel when the successful dial returns.
func (p *proxyRoute) dialConnectUDP(ctx, owner context.Context, addr string, cfg *tls.Config, opts *quic.Config, stats *ConnStats) (*quic.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || !validPort(port) {
		return nil, errors.New("goyla: invalid CONNECT-UDP target")
	}
	host, err = proxyHost(host)
	if err != nil {
		return nil, err
	}
	outer := &quic.Config{
		EnableDatagrams: !p.capsuleOnly, MaxIncomingStreams: -1,
		HandshakeIdleTimeout: opts.HandshakeIdleTimeout, MaxIdleTimeout: opts.MaxIdleTimeout,
	}
	proxy, err := dialQUICAddr(ctx, p.address, p.tlsConfig, outer)
	if err != nil {
		return nil, err
	}
	tunnel := &connectUDPPackets{
		proxy: proxy, target: tunnelTarget(addr),
		packets: make(chan []byte, 1), readDone: make(chan struct{}),
	}
	stop := context.AfterFunc(ctx, func() { _ = tunnel.Close() }) // Abort blocked negotiation.
	defer stop()
	if err := tunnel.open(ctx, p.address, host, port); err != nil {
		_ = tunnel.Close() // This failed setup owns the entire outer connection.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}

	// Reserve space for the outer QUIC and HTTP Datagram headers. The inner
	// connection cannot probe the UDP path independently of the proxy.
	inner := opts.Clone()
	inner.InitialPacketSize = 1200
	inner.DisablePathMTUDiscovery = true
	conn, err := quic.Dial(ctx, tunnel, tunnel.target, cfg, inner)
	if err != nil {
		_ = tunnel.Close() // The inner handshake did not acquire the tunnel.
		return nil, err
	}
	// The inner connection drains its send queue before its context ends.
	// A proxy withholding stream credit can block that drain, so the owner
	// must be able to interrupt the outer hop independently of the inner one.
	stopOwner := context.AfterFunc(owner, func() { _ = tunnel.Close() })
	if stats != nil {
		stats.proxyOpened.Add(1)
		context.AfterFunc(proxy.Context(), func() { stats.proxyClosed.Add(1) })
	}
	context.AfterFunc(conn.Context(), func() {
		defer stopOwner()
		var app *quic.ApplicationError
		localClose := errors.As(context.Cause(conn.Context()), &app) && !app.Remote
		if localClose && app.ErrorCode == quic.ApplicationErrorCode(http3.ErrCodeNoError) {
			tunnel.drain(owner)
		}
		_ = tunnel.Close() // Release the outer connection on every exit path.
	})
	return conn, nil
}

// drain gives the relay a bounded opportunity to forward the inner close.
// A capsule FIN follows the last packet in stream order. A FIN could overtake
// an unreliable datagram, so leave that stream open during the grace period.
func (p *connectUDPPackets) drain(owner context.Context) {
	if owner.Err() != nil || p.proxy.Context().Err() != nil {
		return
	}
	if !p.datagrams {
		// A late close retransmission may still own the stream. Never
		// race FIN with a write or block shutdown behind withheld credit.
		if !p.writeMu.TryLock() {
			return
		}
		err := p.stream.Close()
		p.writeMu.Unlock()
		if err != nil {
			return
		}
	}
	// A relay may never return FIN. This is not an origin acknowledgement.
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-owner.Done():
	case <-p.proxy.Context().Done():
	case <-timer.C:
	}
}

// tunnelTarget identifies the single remote address without a local DNS lookup.
type tunnelTarget string

// Network reports the protocol carried by CONNECT-UDP.
func (a tunnelTarget) Network() string { return "udp" }

// String returns the original target authority.
func (a tunnelTarget) String() string { return string(a) }

// connectUDPPackets adapts a single CONNECT stream to quic.Dial. It is not
// shared between destinations, even when they use the same proxy.
type connectUDPPackets struct {
	proxy     *quic.Conn
	target    tunnelTarget
	stream    *http3.RequestStream
	packets   chan []byte
	readDone  chan struct{}
	readOnce  sync.Once
	datagrams bool
	writeMu   sync.Mutex
}

// open creates a fresh CONNECT request, never copying origin headers. RFC 9298
// expands the IPv6 host without brackets and escapes its colons as path data.
func (p *connectUDPPackets) open(ctx context.Context, authority, host, port string) error {
	// Advertise HTTP Datagrams only when enabled on our outer QUIC hop.
	// A capable proxy alone must not override an explicit capsule route.
	support := p.proxy.ConnectionState().SupportsDatagrams
	tr := &http3.Transport{EnableDatagrams: support.Local, DisableCompression: true}
	client := tr.NewClientConn(p.proxy)
	stream, err := client.OpenRequestStream(ctx)
	if err != nil {
		return err
	}
	path := "/.well-known/masque/udp/" + url.QueryEscape(host) + "/" + port + "/"
	req, err := http.NewRequestWithContext(ctx, http.MethodConnect, "https://"+authority+path, nil)
	if err != nil {
		return errors.New("goyla: invalid CONNECT-UDP endpoint")
	}
	req.Proto = "connect-udp"
	req.Header.Set(http3.CapsuleProtocolHeader, "?1")
	if err := stream.SendRequestHeader(req); err != nil {
		return err
	}
	resp, err := stream.ReadResponse()
	if err != nil {
		return err
	}
	capsule := resp.Header.Values(http3.CapsuleProtocolHeader)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || len(capsule) != 1 || capsule[0] != "?1" {
		_ = resp.Body.Close() // A rejected tunnel must never carry an origin packet.
		return errors.New("goyla: CONNECT-UDP negotiation rejected")
	}

	p.stream = stream
	p.datagrams = support.Local && support.Remote && client.Settings().EnableDatagrams
	go p.readCapsules(resp.Body)
	if p.datagrams {
		go p.readDatagrams()
	}
	return nil
}

// readCapsules consumes stream control data even when QUIC datagrams are
// negotiated. Bound allocations before accepting a capsule's declared length.
func (p *connectUDPPackets) readCapsules(body io.ReadCloser) {
	defer func() {
		// No caller remains to receive cleanup errors after the read loop ends.
		_ = body.Close()
		_ = p.Close()
	}()
	parser := http3.NewCapsuleParser(body)
	for {
		kind, value, err := parser.Next()
		if err != nil {
			return
		}
		if kind != 0 {
			if err := value.Discard(); err != nil {
				return
			}
			continue
		}
		if value.Remaining() > 65527+8 { // Maximum UDP payload plus a QUIC variable-length context ID.
			return
		}
		packet, err := io.ReadAll(value)
		if err != nil || !p.deliver(packet) {
			return
		}
	}
}

// readDatagrams receives only datagrams associated with this CONNECT stream.
func (p *connectUDPPackets) readDatagrams() {
	defer func() { _ = p.Close() }() // Also wake the capsule reader after a reset.
	for {
		packet, err := p.stream.ReceiveDatagram(p.proxy.Context())
		if err != nil || !p.deliver(packet) {
			return
		}
	}
}

// deliver strips the context ID. Unknown contexts are not origin packets.
func (p *connectUDPPackets) deliver(packet []byte) bool {
	id, n, err := quicvarint.Parse(packet)
	if err != nil {
		return false
	}
	if id != 0 {
		return true
	}
	select {
	case p.packets <- packet[n:]:
		return true
	case <-p.proxy.Context().Done():
		return false
	}
}

// ReadFrom returns one complete inner packet, never a truncated prefix.
func (p *connectUDPPackets) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		select {
		case packet := <-p.packets:
			if len(packet) <= len(b) {
				return copy(b, packet), p.target, nil
			}
		case <-p.readDone:
			return 0, nil, net.ErrClosed
		case <-p.proxy.Context().Done():
			return 0, nil, net.ErrClosed
		}
	}
}

// WriteTo sends context zero on the negotiated carrier. Capsule framing and
// its payload must be serialized together across concurrent packet writes.
func (p *connectUDPPackets) WriteTo(b []byte, addr net.Addr) (int, error) {
	if addr != p.target {
		return 0, errors.New("goyla: unexpected CONNECT-UDP destination")
	}
	packet := make([]byte, len(b)+1)
	copy(packet[1:], b)
	if p.datagrams {
		if err := p.stream.SendDatagram(packet); err != nil {
			return 0, err
		}
	} else {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		if p.stream.Context().Err() != nil {
			return 0, net.ErrClosed
		}
		err := http3.WriteCapsule(quicvarint.NewWriter(p.stream), 0, packet)
		if err != nil {
			return 0, err
		}
	}
	return len(b), nil
}

// LocalAddr is the actual UDP endpoint of the outer connection.
func (p *connectUDPPackets) LocalAddr() net.Addr { return p.proxy.LocalAddr() }

// Close releases the dedicated tunnel and wakes both readers and writers.
func (p *connectUDPPackets) Close() error {
	return p.proxy.CloseWithError(quic.ApplicationErrorCode(http3.ErrCodeNoError), "")
}

// SetReadDeadline handles quic.Dial's terminal read interruption. This
// single-use transport is never rearmed or shared with another connection.
func (p *connectUDPPackets) SetReadDeadline(t time.Time) error {
	if t.IsZero() {
		return nil
	}
	if t.After(time.Now()) {
		return errors.ErrUnsupported
	}
	// quic.Dial interrupts its packet reader after queuing CONNECTION_CLOSE.
	// Closing the proxy here would discard that packet before it can leave.
	p.readOnce.Do(func() { close(p.readDone) })
	return nil
}

// SetWriteDeadline bounds stream writes for the capsule carrier.
func (p *connectUDPPackets) SetWriteDeadline(t time.Time) error {
	return p.stream.SetWriteDeadline(t)
}

// SetDeadline applies both deadlines to the dedicated packet transport.
func (p *connectUDPPackets) SetDeadline(t time.Time) error {
	if err := p.SetReadDeadline(t); err != nil {
		return err
	}
	return p.SetWriteDeadline(t)
}
