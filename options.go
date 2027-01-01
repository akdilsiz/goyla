package goyla

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valyala/fasthttp"
)

// Options configures [NewClientWithOptions] and [NewClientWithResponse].
// The zero value uses the same settings as [NewClient]. A zero or negative
// duration selects the default; it does not disable a timeout.
type Options struct {
	// RequestFormat controls body encoding and Content-Type. The default accepts raw bytes only.
	RequestFormat Format

	// ResponseFormat controls Accept and decoding. The default preserves JSON behavior.
	ResponseFormat Format

	// RequestCharset selects the wire encoding for serialized text. Use an IANA
	// name such as "windows-1254", "gb18030" or "shift_jis". Raw bytes are not converted.
	RequestCharset string

	// ResponseCharset selects the expected wire encoding. An empty name lets
	// Content-Type, a Unicode BOM or the XML declaration select it, defaulting to UTF-8.
	ResponseCharset string

	// RequestCompression encodes nonempty HTTP bodies after serialization.
	// The zero value sends the original bytes.
	RequestCompression Compression

	// AcceptCompression advertises the listed HTTP codings and enables decoding.
	// An empty list leaves headers and response bytes under caller control.
	AcceptCompression []Compression

	// MaxResponseBytes bounds wire and decoded bytes separately. Zero uses
	// DefaultMaxResponseBytes for explicit formats, streams and opted-in response
	// compression. Otherwise FormatDefault retains its existing behavior.
	MaxResponseBytes int

	// MaxJSONLLineBytes bounds one record, excluding its LF or CRLF delimiter.
	// Zero uses DefaultMaxJSONLLineBytes.
	MaxJSONLLineBytes int

	// ReadTimeout limits a full response read. The default is [DefaultReadTimeout].
	ReadTimeout time.Duration

	// WriteTimeout limits a full request write. The default is [DefaultWriteTimeout].
	WriteTimeout time.Duration

	// MaxConnWaitTimeout limits the wait for a free connection.
	// The default is [DefaultMaxConnWaitTimeout].
	MaxConnWaitTimeout time.Duration

	// MaxConnDuration limits connection age when the pool reuses a connection.
	// The default is [DefaultMaxConnDuration].
	MaxConnDuration time.Duration

	// MaxIdleConnDuration limits idle time in the connection pool.
	// The default is [DefaultMaxIdleConnDuration].
	MaxIdleConnDuration time.Duration

	// DialTimeout overrides the connect timeout for direct connections only.
	// By default the underlying fasthttp dialer chooses the timeout.
	DialTimeout time.Duration

	// TCPKeepAlive is the TCP keep-alive period of direct connections.
	// [TypedClient.WithProxy] replaces the dialer. Neither dial option will
	// apply to proxied connections.
	TCPKeepAlive time.Duration

	// Proxy enables an explicit or environment-selected proxy. A nil pointer
	// keeps the direct dialer and never reads proxy environment settings.
	Proxy *ProxyOptions

	// Stats collects connection counts. Leave it nil to disable counting.
	Stats *ConnStats
}

// ConnStats counts connections, not requests. A single pooled connection may
// serve many requests. The zero value is ready for concurrent use. Share a
// pointer across clients to aggregate their counters; do not copy it after use.
type ConnStats struct {
	opened      atomic.Int64
	closed      atomic.Int64
	proxyOpened atomic.Int64
	proxyClosed atomic.Int64
}

// Opened returns how many connections were opened.
func (s *ConnStats) Opened() int64 {
	return s.opened.Load()
}

// Closed counts the first Close call on each tracked connection. Repeated
// calls on the same connection do not increment the counter.
func (s *ConnStats) Closed() int64 {
	return s.closed.Load()
}

// ProxyOpened returns the number of successfully established proxy tunnels.
func (s *ConnStats) ProxyOpened() int64 {
	return s.proxyOpened.Load()
}

// ProxyClosed returns the number of established tunnels closed so far.
func (s *ConnStats) ProxyClosed() int64 {
	return s.proxyClosed.Load()
}

// countingConn counts its first Close; fasthttp may close a connection twice.
type countingConn struct {
	net.Conn
	stats   *ConnStats
	once    sync.Once
	proxied bool
}

func (c *countingConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.stats.closed.Add(1)
		if c.proxied {
			c.stats.proxyClosed.Add(1)
		}
	})

	return err
}

// positiveOr returns value, or fallback when value is zero or negative.
func positiveOr(value time.Duration, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}

	return fallback
}

// countConn wraps conn so its open and close are counted; nil stats leaves it as is.
func countConn(stats *ConnStats, conn net.Conn) net.Conn {
	if stats == nil {
		return conn
	}

	stats.opened.Add(1)

	return &countingConn{Conn: conn, stats: stats}
}

// dialBudget caps the remaining request time without extending a shorter
// deadline. Without a positive cap, it preserves the dialer's fallback input.
func dialBudget(remaining, dialTimeout time.Duration) time.Duration {
	if dialTimeout > 0 && (remaining <= 0 || dialTimeout < remaining) {
		return dialTimeout
	}

	return remaining
}

// newDialTimeout returns nil (fasthttp default dialing) unless an option needs
// a custom dialer. Without DialTimeout/TCPKeepAlive it dials exactly like the
// fasthttp default, so only the counting is added.
func newDialTimeout(opts Options) fasthttp.DialFuncWithTimeout {
	if opts.DialTimeout <= 0 && opts.TCPKeepAlive <= 0 && opts.Stats == nil {
		return nil
	}

	var dialer *fasthttp.TCPDialer
	if opts.TCPKeepAlive > 0 {
		dialer = &fasthttp.TCPDialer{Concurrency: 1000, KeepAlive: opts.TCPKeepAlive}
	}

	// Do not retain the caller's proxy configuration in the direct dialer.
	dialTimeout, stats := opts.DialTimeout, opts.Stats
	return func(addr string, timeout time.Duration) (net.Conn, error) {
		var conn net.Conn
		var err error

		timeout = dialBudget(timeout, dialTimeout)

		switch {
		case dialer != nil:
			conn, err = dialer.DialTimeout(addr, positiveOr(timeout, fasthttp.DefaultDialTimeout))
		case timeout > 0:
			conn, err = fasthttp.DialTimeout(addr, timeout)
		default:
			conn, err = fasthttp.Dial(addr)
		}

		if err != nil {
			return nil, err
		}

		return countConn(stats, conn), nil
	}
}

// retryIfNotTimeout decides whether fasthttp repeats a failed request. A timeout
// is never retried: every attempt would wait for the full timeout again and a
// slow host would block the caller for up to five timeouts. Any other error
// (a stale or broken reused connection) is retried only for the requests fasthttp
// itself treats as idempotent (GET, HEAD, PUT, QUERY), so POST never changes.
// resetTimeout is false, which is the fasthttp default when no RetryIfErr is set.
func retryIfNotTimeout(req *fasthttp.Request, _ int, err error) (resetTimeout bool, retry bool) {
	var netErr net.Error

	timedOut := errors.Is(err, fasthttp.ErrTimeout) ||
		errors.Is(err, fasthttp.ErrDialTimeout) ||
		(errors.As(err, &netErr) && netErr.Timeout())
	if timedOut {
		return false, false
	}

	idempotent := req.Header.IsGet() || req.Header.IsHead() || req.Header.IsPut() || req.Header.IsQuery()

	return false, idempotent
}
