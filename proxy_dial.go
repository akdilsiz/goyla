package http_client

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/valyala/fasthttp"
	"golang.org/x/net/proxy"
)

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
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, context.DeadlineExceeded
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
		return nil, errors.New("http_client: proxy CONNECT write failed")
	}

	// Keep the header parser bounded and preserve any read-ahead for the target.
	reader := bufio.NewReaderSize(conn, 16<<10)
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
