package goyla

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/valyala/fasthttp"
	"golang.org/x/net/proxy"
)

// transientProxyError keeps the existing message without retaining the
// proxy address or credentials. Only WebSocket reconnects use this type.
type transientProxyError string

// Error returns a fixed diagnostic, never the underlying network error.
func (e transientProxyError) Error() string { return string(e) }

// retryProxyTransport classifies failures before an HTTP CONNECT response.
// Unknown DNS failures and missing records are not evidence of a short outage.
func retryProxyTransport(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return !dns.IsNotFound && (dns.IsTemporary || dns.IsTimeout)
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var code syscall.Errno
	if !errors.As(err, &code) {
		return false
	}
	switch code {
	case syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.ECONNABORTED,
		syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.EPIPE, syscall.ETIMEDOUT:
		return true
	}
	return runtime.GOOS == "windows" && retryWinsock(code)
}

// retryWinsock maps native Windows socket errors, which are distinct from
// the POSIX compatibility constants in Go's Windows syscall package.
func retryWinsock(code syscall.Errno) bool {
	const (
		netUnreachable  = 10051
		connAborted     = 10053
		connReset       = 10054
		timedOut        = 10060
		connRefused     = 10061
		hostUnreachable = 10065
	)
	switch code {
	case netUnreachable, connAborted, connReset, timedOut, connRefused, hostUnreachable:
		return true
	default:
		return false
	}
}

// connect budgets TCP dialing separately from proxy TLS and tunnel negotiation.
// Never forward the proxy's raw error or challenge headers to application logs.
func (p *proxyRoute) connect(ctx context.Context, addr string, timeout time.Duration) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || !validPort(port) || strings.ContainsAny(host, "\r\n\t ") {
		return nil, errors.New("http_client: invalid tunnel destination")
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	raw, err := p.dialer.DialContext(ctx, p.network, p.address)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var dns *net.DNSError
		if errors.As(err, &dns) && (dns.IsNotFound || errors.Is(err, context.Canceled)) {
			return nil, errors.New("http_client: proxy dial failed")
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, context.DeadlineExceeded
		}
		if retryProxyTransport(err) {
			return nil, transientProxyError("http_client: proxy dial failed")
		}
		return nil, errors.New("http_client: proxy dial failed")
	}

	setup, cancel := context.WithTimeout(ctx, p.connectTimeout)
	defer cancel()
	// On cancellation close the underlying socket even if TLS or a proxy read blocks.
	stop := context.AfterFunc(setup, func() { _ = raw.Close() })
	conn, err := p.negotiate(setup, raw, addr)
	stopped := stop()
	if !stopped || setup.Err() != nil || err != nil {
		_ = raw.Close()
		if setup.Err() != nil {
			return nil, setup.Err()
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, context.DeadlineExceeded
		}
		return nil, err
	}
	return conn, nil
}

// negotiate opens the requested tunnel without falling back to a direct dial.
func (p *proxyRoute) negotiate(ctx context.Context, raw net.Conn, addr string) (net.Conn, error) {
	if p.scheme == "socks5" || p.scheme == "socks5h" {
		return p.socks(ctx, raw, addr)
	}
	conn := raw
	if p.tlsConfig != nil {
		secure := tls.Client(raw, p.tlsConfig)
		if err := secure.HandshakeContext(ctx); err != nil {
			return nil, errors.New("http_client: proxy TLS handshake failed")
		}
		conn = secure
	}

	req := http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: addr}, Host: addr, Header: make(http.Header)}
	if p.user != nil {
		password, _ := p.user.Password()
		credentials := p.user.Username() + ":" + password
		req.Header.Set(fasthttp.HeaderProxyAuthorization, "Basic "+base64.StdEncoding.EncodeToString([]byte(credentials)))
	}
	if err := req.Write(conn); err != nil {
		if retryProxyTransport(err) {
			return nil, transientProxyError("http_client: proxy CONNECT write failed")
		}
		return nil, errors.New("http_client: proxy CONNECT write failed")
	}

	// Keep the header parser bounded and preserve any read-ahead for the target.
	reader := bufio.NewReaderSize(conn, 16<<10)
	// fasthttp collapses first-read errors into EOF. Inspect the original
	// cause without consuming any bytes; partial replies remain terminal.
	if _, err := reader.Peek(1); err != nil {
		if retryProxyTransport(err) {
			return nil, transientProxyError("http_client: invalid proxy CONNECT response")
		}
		return nil, errors.New("http_client: invalid proxy CONNECT response")
	}
	var reply fasthttp.Response
	reply.SkipBody = true
	if err := reply.Read(reader); err != nil {
		return nil, errors.New("http_client: invalid proxy CONNECT response")
	}
	if reply.StatusCode() != http.StatusOK {
		return nil, fmt.Errorf("http_client: proxy CONNECT returned HTTP %d", reply.StatusCode())
	}
	// fasthttp treats a Handshake method as evidence of end-to-end TLS.
	// Expose net.Conn only, so target verification still runs inside proxy TLS.
	return &tunnelConn{Conn: conn, reader: reader}, nil
}

type tunnelConn struct {
	net.Conn
	reader *bufio.Reader
}

// Read consumes the CONNECT parser's buffered bytes before reading the socket.
func (c *tunnelConn) Read(b []byte) (int, error) {
	return c.reader.Read(b)
}

// socks uses the connected socket so DialTimeout and ConnectTimeout stay separate.
func (p *proxyRoute) socks(ctx context.Context, raw net.Conn, addr string) (net.Conn, error) {
	var auth *proxy.Auth
	if p.user != nil {
		password, _ := p.user.Password()
		auth = &proxy.Auth{User: p.user.Username(), Password: password}
	}
	d, err := proxy.SOCKS5(p.network, p.address, auth, nil)
	if err != nil {
		return nil, errors.New("http_client: invalid SOCKS configuration")
	}
	negotiator, ok := d.(interface {
		DialWithConn(context.Context, net.Conn, string, string) (net.Addr, error)
	})
	if !ok {
		return nil, errors.New("http_client: unsupported SOCKS dialer")
	}
	if _, err = negotiator.DialWithConn(ctx, raw, "tcp", addr); err != nil {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, context.DeadlineExceeded
		}
		return nil, errors.New("http_client: SOCKS negotiation failed")
	}
	return raw, nil
}
