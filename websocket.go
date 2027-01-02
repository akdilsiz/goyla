package goyla

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/fasthttp/websocket"
	"github.com/valyala/fasthttp"
)

// WebSocketOptions controls the lifetime of a WebSocket connection. Zero
// durations use the documented defaults. Negative durations are invalid.
type WebSocketOptions struct {
	// AutoReconnect retries transient disconnects, not the initial dial or failed writes.
	AutoReconnect bool
	// HandshakeTimeout bounds a single dial and HTTP upgrade (default 15s).
	HandshakeTimeout time.Duration
	// PingInterval controls keepalive pings (default 10s).
	PingInterval time.Duration
	// PongTimeout must exceed PingInterval (default 30s).
	PongTimeout time.Duration
	// IncomingQueueSize is the number of complete unread messages (default 1).
	IncomingQueueSize int
	// OutgoingQueueSize bounds queued writes. Zero uses direct writer handoff.
	OutgoingQueueSize int
	// MaxQueuedBytes caps combined queued payload bytes, not in-flight I/O.
	// Zero uses 32 MiB or the configured message limit, whichever is larger.
	MaxQueuedBytes int
}

// WebSocket is a live session. Use one reader. Writes are serialized and
// complete after the local write, not after a peer acknowledgement. Call
// Close when finished. A WebSocket must not be copied.
type WebSocket struct {
	ctx              context.Context
	cancel           context.CancelCauseFunc
	done             chan struct{}
	queue            socketQueue
	incoming         chan socketMessage
	outgoing         chan socketMessage
	options          WebSocketOptions
	writeTimeout     time.Duration
	limit, lineLimit int
}

type socketMessage struct {
	kind   int
	data   []byte
	result chan error
}

// DialWebSocket upgrades a path at the client's origin (HTTPS becomes WSS,
// HTTP becomes WS). The session ends when either context is canceled. The
// caller owns the connection and must close it. Limits are in wire bytes.
func DialWebSocket[T any](ctx context.Context, c TypedClient[T], path string, opts WebSocketOptions) (*WebSocket, error) {
	base, ok := c.(*client[T])
	if !ok || base == nil {
		return nil, errors.New("goyla: expected a Goyla client")
	}
	if err := base.ctx.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if base.pool != nil && base.pool.connectUDP != nil {
		return nil, errors.New("goyla: WebSocket requires a TCP route, not CONNECT-UDP")
	}
	if opts.HandshakeTimeout < 0 || opts.PingInterval < 0 || opts.PongTimeout < 0 {
		return nil, errors.New("goyla: negative WebSocket timeout")
	}
	opts.HandshakeTimeout = positiveOr(opts.HandshakeTimeout, 15*time.Second)
	opts.PingInterval = positiveOr(opts.PingInterval, 10*time.Second)
	opts.PongTimeout = positiveOr(opts.PongTimeout, 30*time.Second)
	if opts.PingInterval >= opts.PongTimeout {
		return nil, errors.New("goyla: ping interval must be shorter than pong timeout")
	}

	invalidIn := opts.IncomingQueueSize < 0 || opts.IncomingQueueSize > maxSocketQueueSize
	invalidOut := opts.OutgoingQueueSize < 0 || opts.OutgoingQueueSize > maxSocketQueueSize
	if invalidIn || invalidOut || opts.MaxQueuedBytes < 0 {
		return nil, errors.New("goyla: invalid WebSocket queue limits")
	}
	if opts.IncomingQueueSize == 0 {
		opts.IncomingQueueSize = 1
	}
	if opts.MaxQueuedBytes == 0 {
		opts.MaxQueuedBytes = max(32<<20, base.formats.responseLimit())
	}

	client := base.copy()
	// Validate the exact target before giving the upgrade any client headers.
	var req fasthttp.Request
	if _, err := client.prepareRequest(&req, fasthttp.MethodGet, path); err != nil {
		return nil, err
	}
	endpoint, err := url.Parse(client._url.String() + path)
	if err != nil || endpoint.Host != client._url.Host || endpoint.Scheme != client._url.Scheme {
		return nil, errors.New("goyla: invalid WebSocket endpoint")
	}
	if endpoint.User != nil || endpoint.Fragment != "" {
		return nil, errors.New("goyla: invalid WebSocket endpoint")
	}
	if endpoint.Scheme == "https" {
		endpoint.Scheme = "wss"
	} else {
		endpoint.Scheme = "ws"
	}
	// The dialer owns the upgrade and framing headers. Proxy credentials
	// belong only to the existing tunnel negotiation, never to the peer.
	for key := range client.headers {
		switch http.CanonicalHeaderKey(key) {
		case fasthttp.HeaderHost, fasthttp.HeaderConnection, fasthttp.HeaderUpgrade,
			fasthttp.HeaderProxyAuthorization, fasthttp.HeaderContentLength,
			fasthttp.HeaderTransferEncoding, fasthttp.HeaderContentType, fasthttp.HeaderAccept,
			fasthttp.HeaderKeepAlive, fasthttp.HeaderTrailer, fasthttp.HeaderProxyConnection, fasthttp.HeaderExpect:
			delete(client.headers, key)
		default:
			if strings.EqualFold(key, fasthttp.HeaderTE) || strings.HasPrefix(strings.ToLower(key), "sec-websocket-") {
				delete(client.headers, key)
			}
		}
	}

	life, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(base.ctx, func() { cancel(base.ctx.Err()) })
	s := &WebSocket{
		ctx:          life,
		cancel:       cancel,
		done:         make(chan struct{}),
		incoming:     make(chan socketMessage, opts.IncomingQueueSize),
		options:      opts,
		writeTimeout: client.client.WriteTimeout,
		limit:        min(client.formats.responseLimit(), opts.MaxQueuedBytes),
		lineLimit:    client.formats.lineLimit(),
	}
	if opts.OutgoingQueueSize == 0 {
		s.outgoing = make(chan socketMessage)
	} else {
		s.queue.ready = make(chan struct{}, 1)
	}
	dial := func() (*websocket.Conn, error) {
		return client.dialSocket(life, endpoint.String(), opts.HandshakeTimeout)
	}
	conn, err := dial()
	if err != nil {
		stop()
		cancel(err)
		return nil, err
	}
	go func() {
		defer close(s.done)
		defer close(s.incoming)
		defer stop()
		cancel(s.run(conn, dial))
		s.finishWrites()
	}()
	return s, nil
}

// dialSocket binds the proxy and upgrade to the same cancellation budget.
// A rejected legacy proxy configuration must never become a direct dial.
func (r *client[T]) dialSocket(ctx context.Context, endpoint string, timeout time.Duration) (*websocket.Conn, error) {
	attempt, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var stop func() bool
	d := websocket.Dialer{TLSClientConfig: r.client.TLSConfig}
	d.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if r.proxyErr != nil {
			return nil, r.proxyErr
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var conn net.Conn
		var err error
		if r.proxy != nil && !r.proxy.bypasses(addr) {
			// The attempt context already bounds the complete tunnel setup.
			conn, err = r.proxyDial(ctx)(addr, 0)
		} else {
			// fasthttp's duration-only dial uses a detached context. Preserve
			// its IPv4 selection and settings on configured and bypass routes.
			if r.directDial != nil || r.proxy != nil {
				network = "tcp4"
			}
			direct := net.Dialer{Timeout: positiveOr(r.dialTimeout, 0), KeepAlive: positiveOr(r.tcpKeepAlive, 0)}
			conn, err = direct.DialContext(ctx, network, addr)
			if err == nil {
				conn = countConn(r.stats, conn)
			}
		}
		if err != nil {
			return nil, err
		}
		// Cancel a blocked HTTP upgrade even before the server sends headers.
		stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
		return conn, nil
	}
	conn, resp, err := d.DialContext(attempt, endpoint, r.headers)
	if stop != nil {
		stop()
	}
	if resp != nil {
		// The dialer returns a detached in-memory body, not the live connection.
		_ = resp.Body.Close()
	}
	// A rejected upgrade is final even when the dialer spent the remaining
	// attempt budget reading its error body. Session cancellation still wins.
	if ctx.Err() == nil && resp != nil && err != nil {
		return nil, fmt.Errorf("goyla: WebSocket upgrade failed (HTTP %d)", resp.StatusCode)
	}
	if attempt.Err() != nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, attempt.Err()
	}
	if err != nil {
		return nil, err
	}
	if resp.Header.Get(fasthttp.HeaderSecWebSocketExtensions) != "" || conn.Subprotocol() != "" {
		_ = conn.Close()
		return nil, errors.New("goyla: unsolicited WebSocket negotiation")
	}
	return conn, nil
}

// Close stops reconnects, shuts down the socket and waits for its reader.
// Repeated calls are safe.
func (s *WebSocket) Close() error {
	s.cancel(net.ErrClosed)
	<-s.done
	return nil
}

// run keeps a single connection owner. Never retry a message: a failed
// write may already have reached the peer.
func (s *WebSocket) run(conn *websocket.Conn, dial func() (*websocket.Conn, error)) error {
	var delay time.Duration
	for {
		started := time.Now()
		err := s.serve(conn)
		if !s.options.AutoReconnect || !retrySocket(err) {
			return err
		}
		// A short-lived upgrade is not a recovery. Keep the accumulated
		// delay until a connection has survived a full heartbeat window.
		if time.Since(started) >= s.options.PongTimeout {
			delay = 0
		}
		conn, err = s.reconnect(dial, &delay)
		if err != nil {
			return err
		}
	}
}

// reconnect owns the backoff across both failed upgrades and rapid drops.
// Only the supervisor calls it, after the previous reader has exited.
func (s *WebSocket) reconnect(dial func() (*websocket.Conn, error), delay *time.Duration) (*websocket.Conn, error) {
	for {
		*delay = min(max(100*time.Millisecond, *delay*2), 25*time.Second)
		select {
		case <-s.ctx.Done():
			return nil, context.Cause(s.ctx)
		case <-time.After(*delay):
		}
		// Both cases can be ready when a deadline coincides with the timer.
		if cause := context.Cause(s.ctx); cause != nil {
			return nil, cause
		}
		conn, err := dial()
		if err == nil || !retrySocket(err) {
			return conn, err
		}
	}
}

// retrySocket excludes protocol, policy, certificate and HTTP upgrade errors.
func retrySocket(err error) bool {
	// net/http reports a dropped upgrade before the status line as EOF,
	// not necessarily as a net.Error. A received HTTP rejection is terminal.
	var transient transientProxyError
	if errors.As(err, &transient) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var networkError net.Error
	if errors.As(err, &networkError) {
		return true
	}
	return websocket.IsCloseError(err,
		websocket.CloseAbnormalClosure, websocket.CloseGoingAway,
		websocket.CloseServiceRestart, websocket.CloseTryAgainLater)
}

// serve serializes pings and application writes and joins the reader before
// another connection can take over the session.
func (s *WebSocket) serve(conn *websocket.Conn) error {
	// Explicit Close lets the writer send a bounded normal-close frame.
	// Parent cancellation must interrupt blocked I/O immediately instead.
	stop := context.AfterFunc(s.ctx, func() {
		if !errors.Is(context.Cause(s.ctx), net.ErrClosed) {
			_ = conn.Close()
		}
	})
	defer stop()
	conn.SetReadLimit(int64(s.limit))
	refresh := func(string) error { return conn.SetReadDeadline(time.Now().Add(s.options.PongTimeout)) }
	conn.SetPongHandler(refresh)
	if err := refresh(""); err != nil {
		_ = conn.Close()
		return err
	}
	quit := make(chan struct{})
	readDone := make(chan struct{})
	var readErr error
	go func() {
		defer close(readDone)
		readErr = s.readLoop(conn, quit)
	}()
	defer func() {
		close(quit)
		_ = conn.Close()
		<-readDone
	}()
	ticker := time.NewTicker(s.options.PingInterval)
	defer ticker.Stop()
	for {
		var msg socketMessage
		select {
		case <-s.ctx.Done():
			cause := context.Cause(s.ctx)
			if errors.Is(cause, net.ErrClosed) {
				deadline := time.Now().Add(min(time.Second, s.writeTimeout))
				frame := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
				// Best effort: the peer may already have closed its socket.
				_ = conn.WriteControl(websocket.CloseMessage, frame, deadline)
			}
			return cause
		case <-readDone:
			return readErr
		case <-ticker.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(s.writeTimeout)); err != nil {
				return err
			}
			continue
		case msg = <-s.outgoing:
			// Direct handoff; the caller now waits for the write result.
		case <-s.queue.ready:
			var ok bool
			msg, ok = s.takeWrite()
			if !ok {
				continue
			}
		}
		if cause := context.Cause(s.ctx); cause != nil {
			msg.result <- cause
			continue
		}
		err := conn.SetWriteDeadline(time.Now().Add(s.writeTimeout))
		if err == nil {
			err = conn.WriteMessage(msg.kind, msg.data)
		}
		msg.result <- err
		if err != nil {
			return err
		}
	}
}

// readLoop continuously processes control frames, even between application reads.
func (s *WebSocket) readLoop(conn *websocket.Conn, quit <-chan struct{}) error {
	for {
		kind, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		if kind == websocket.TextMessage && !utf8.Valid(data) {
			return errors.New("goyla: invalid WebSocket UTF-8")
		}
		if err := s.deliver(socketMessage{kind: kind, data: data}, quit); err != nil {
			return err
		}
	}
}
