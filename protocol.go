package goyla

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/valyala/fasthttp"
)

// protocolPool belongs to a client configuration, not an individual request.
// Header-only copies share it; changing trust, a pin or a proxy detaches it.
type protocolPool struct {
	version    HTTPVersion
	owner      context.Context
	once       sync.Once
	rt         http.RoundTripper
	connectUDP *proxyRoute

	idleMu    sync.Mutex
	idleTimer *time.Timer
	active    int
}

// beginHTTP3 counts the response body as active, not just the header exchange.
func (p *protocolPool) beginHTTP3() {
	p.idleMu.Lock()
	defer p.idleMu.Unlock()
	if p.idleTimer != nil {
		p.idleTimer.Stop()
		p.idleTimer = nil
	}
	p.active++
}

// endHTTP3 starts one eviction timer when the last caller releases the pool.
// The driver checks for active streams again under its own connection lock.
func (p *protocolPool) endHTTP3(idle time.Duration) {
	p.idleMu.Lock()
	defer p.idleMu.Unlock()
	p.active--
	if p.active != 0 || p.owner.Err() != nil {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(idle, func() {
		p.idleMu.Lock()
		if p.idleTimer != timer {
			p.idleMu.Unlock()
			return
		}
		p.idleTimer = nil
		p.idleMu.Unlock()
		if tr, ok := p.rt.(*http3.Transport); ok {
			tr.CloseIdleConnections()
		}
	})
	p.idleTimer = timer
}

// newProtocolTransport snapshots the configured TLS policy on first use. The
// ALPN check runs during the handshake, before any application headers are sent.
func (r *client[T]) newProtocolTransport() http.RoundTripper {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if r.client.TLSConfig != nil {
		cfg = r.client.TLSConfig.Clone()
		cfg.MinVersion = tls.VersionTLS12
	}
	alpn := "h2"
	if r.pool.version == HTTP3 {
		alpn = http3.NextProtoH3
		cfg.MinVersion = tls.VersionTLS13
	}
	cfg.NextProtos = []string{alpn}
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if state.NegotiatedProtocol != alpn {
			return errors.New("goyla: required HTTP protocol was not negotiated")
		}
		return nil
	}

	owner, stats := r.pool.owner, r.stats
	dialTimeout := positiveOr(r.dialTimeout, fasthttp.DefaultDialTimeout)
	if r.pool.version == HTTP3 {
		route := r.pool.connectUDP
		// QUIC counts packet silence even during an active HTTP request.
		// A shorter peer timeout still applies on either hop of a tunnel.
		silence := max(r.client.MaxIdleConnDuration, r.client.ReadTimeout, r.client.WriteTimeout, dialTimeout)
		tr := &http3.Transport{
			TLSClientConfig: cfg, DisableCompression: true,
			QUICConfig: &quic.Config{HandshakeIdleTimeout: dialTimeout, MaxIdleTimeout: silence},
			Dial: func(ctx context.Context, addr string, tlsCfg *tls.Config, opts *quic.Config) (*quic.Conn, error) {
				if err := owner.Err(); err != nil {
					return nil, err
				}
				ctx, cancel := context.WithTimeout(ctx, dialTimeout)
				defer cancel()
				// Bind only the in-flight dial, not the entire transport, to
				// the owner. Established connections register separately below.
				stopDial := context.AfterFunc(owner, cancel)
				defer stopDial()
				// http3.Transport supplies one version on a shared config. Let
				// QUIC negotiate before sending HTTP data, preferring v1 as before.
				origin := opts.Clone()
				origin.Versions = []quic.Version{quic.Version1, quic.Version2}
				var conn *quic.Conn
				var err error
				if route != nil {
					conn, err = route.dialConnectUDP(ctx, owner, addr, tlsCfg, origin, stats)
				} else {
					conn, err = dialQUICAddr(ctx, addr, tlsCfg, origin)
				}
				if err != nil {
					return nil, err
				}
				// A rejected stream can evict a connection from the transport's
				// cache while siblings still use it. Keep it alive until they
				// finish, but never beyond the owning client's lifetime.
				stop := context.AfterFunc(owner, func() {
					_ = conn.CloseWithError(quic.ApplicationErrorCode(http3.ErrCodeNoError), "") // Owner shutdown.
				})
				if stats != nil {
					stats.opened.Add(1)
				}
				context.AfterFunc(conn.Context(), func() {
					stop() // Do not retain retired connections on a long-lived owner.
					if stats == nil {
						return
					}
					stats.closed.Add(1)
				})
				return conn, nil
			},
		}
		return tr
	}

	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	direct := &net.Dialer{Timeout: dialTimeout, KeepAlive: r.tcpKeepAlive}
	route := r.proxy
	tr := &http.Transport{
		Protocols: protocols, TLSClientConfig: cfg, DisableCompression: true,
		TLSHandshakeTimeout: dialTimeout, IdleConnTimeout: r.client.MaxIdleConnDuration,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if route != nil && !route.bypasses(addr) {
				conn, err := route.connect(ctx, addr, 0)
				if err != nil {
					return nil, err
				}
				if stats != nil {
					stats.opened.Add(1)
					stats.proxyOpened.Add(1)
					return &countingConn{Conn: conn, stats: stats, proxied: true}, nil
				}
				return conn, nil
			}
			conn, err := direct.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return countConn(stats, conn), nil
		},
	}
	context.AfterFunc(owner, tr.CloseIdleConnections)
	return tr
}

// protocolBody keeps the request context alive until the last body read, not
// just until the response headers arrive. The pooled response calls Close.
type protocolBody struct {
	io.ReadCloser
	ctx  context.Context
	stop func()
}

// Read preserves the request deadline when the driver reports a stream reset.
func (b *protocolBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if cause := context.Cause(b.ctx); cause != nil {
		return 0, cause
	}
	return n, err
}

// Close releases the request stream without closing another request's socket.
func (b *protocolBody) Close() error {
	b.stop()
	return b.ReadCloser.Close()
}

// sendMultiplexed passes the already validated and encoded request to a strict
// HTTP/2 or HTTP/3 transport. RoundTrip does not follow redirects.
func (r *client[T]) sendMultiplexed(req *fasthttp.Request, resp *fasthttp.Response) error {
	if r.proxyErr != nil {
		return r.proxyErr
	}
	// A transport can still read the body after returning early. Never lend
	// it storage that ReleaseRequest could immediately recycle.
	body := bytes.NewReader(bytes.Clone(req.Body()))
	out, err := http.NewRequestWithContext(r.ctx, string(req.Header.Method()), string(req.Header.RequestURI()), body)
	if err != nil || out.URL.Scheme != "https" || !strings.EqualFold(out.URL.Host, r._url.Host) || out.URL.User != nil {
		return errors.New("goyla: invalid multiplexed request origin")
	}
	if out.Method != http.MethodPut && out.Method != fasthttp.MethodQuery {
		out.GetBody = nil
	}
	for key, value := range req.Header.All() {
		// The authority comes only from the URL. The transport owns framing.
		switch name := http.CanonicalHeaderKey(string(key)); name {
		case fasthttp.HeaderHost, fasthttp.HeaderContentLength, fasthttp.HeaderProxyAuthorization:
			continue
		case fasthttp.HeaderConnection, fasthttp.HeaderKeepAlive, fasthttp.HeaderProxyConnection,
			fasthttp.HeaderTransferEncoding, fasthttp.HeaderUpgrade, fasthttp.HeaderTrailer:
			return errors.New("goyla: connection-specific header not allowed")
		default:
			out.Header.Add(name, string(value))
		}
	}

	pool := r.pool
	pool.once.Do(func() { pool.rt = r.newProtocolTransport() })
	ctx, cancel := context.WithCancelCause(r.ctx)
	expire := func() { cancel(context.DeadlineExceeded) }
	waitTimer := time.AfterFunc(r.client.MaxConnWaitTimeout, expire)
	writeTimeout, readTimeout := r.client.WriteTimeout, r.client.ReadTimeout
	writeTimer := sync.OnceValue(func() *time.Timer {
		waitTimer.Stop()
		return time.AfterFunc(writeTimeout, expire)
	})
	// An early response can race the write completion hook. Start one read
	// budget and keep it running for the entire body, including JSONL.
	readTimer := sync.OnceValue(func() *time.Timer {
		writeTimer().Stop()
		return time.AfterFunc(readTimeout, expire)
	})
	trace := &httptrace.ClientTrace{
		GotConn:      func(httptrace.GotConnInfo) { writeTimer() },
		WroteRequest: func(httptrace.WroteRequestInfo) { readTimer() },
	}
	idle := r.client.MaxIdleConnDuration
	if pool.version == HTTP3 {
		pool.beginHTTP3()
	}
	in, err := pool.rt.RoundTrip(out.WithContext(httptrace.WithClientTrace(ctx, trace)))
	timer := readTimer()
	stop := func() {
		timer.Stop()
		cancel(nil)
		if pool.version == HTTP3 {
			pool.endHTTP3(idle)
		}
	}
	if cause := context.Cause(ctx); cause != nil {
		stop()
		if in != nil {
			_ = in.Body.Close() // The cancellation cause takes precedence.
		}
		return cause
	}
	if err != nil {
		stop()
		return err
	}
	if in.ProtoMajor != int(pool.version) {
		stop()
		_ = in.Body.Close()
		return errors.New("goyla: unexpected HTTP response protocol")
	}
	resp.SetStatusCode(in.StatusCode)
	resp.Header.SetContentType(in.Header.Get(fasthttp.HeaderContentType))
	resp.Header.SetContentEncoding(strings.Join(in.Header.Values(fasthttp.HeaderContentEncoding), ","))
	// HEAD and 304 can advertise the representation length without a body.
	metadataOnly := out.Method == http.MethodHead || in.StatusCode == http.StatusNotModified
	if metadataOnly || in.Body == http.NoBody || in.ContentLength == 0 {
		stop()
		return in.Body.Close()
	}
	if in.ContentLength > int64(r.formats.responseLimit()) {
		stop()
		_ = in.Body.Close()
		return fasthttp.ErrBodyTooLarge
	}
	resp.SetBodyStream(&protocolBody{ReadCloser: in.Body, ctx: ctx, stop: stop}, int(in.ContentLength))
	return nil
}
