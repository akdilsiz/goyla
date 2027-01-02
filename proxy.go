package goyla

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/valyala/fasthttp"
	"golang.org/x/net/http/httpproxy"
	"golang.org/x/net/idna"
)

// ProxyOptions configures a single proxy route. Set URL or FromEnvironment,
// never both. An absent Options.Proxy leaves direct connections unchanged.
type ProxyOptions struct {
	// URL selects http, https, socks5 or socks5h. Userinfo supplies optional credentials.
	URL *url.URL
	// FromEnvironment reads HTTP_PROXY or HTTPS_PROXY for the base URL, plus NO_PROXY.
	FromEnvironment bool
	// NoProxy lists explicit bypasses: domains, IPs, CIDRs or "*".
	NoProxy []string
	// DialTimeout bounds the TCP connection to the proxy (default 3s).
	DialTimeout time.Duration
	// ConnectTimeout bounds proxy TLS and tunnel negotiation together (default 15s).
	ConnectTimeout time.Duration
	// TCPKeepAlive sets the keep-alive period on the proxy connection.
	TCPKeepAlive time.Duration
	// DualStack allows both IP families for proxy hostnames. IPv6 literals always use IPv6.
	DualStack bool
	// TLSConfig applies only to the HTTPS proxy, never to the target server.
	TLSConfig *tls.Config
}

// proxyRoute holds a validated snapshot, independent of subsequent URL or environment edits.
type proxyRoute struct {
	scheme, address, network string
	user                     *url.Userinfo
	tlsConfig                *tls.Config
	dialer                   net.Dialer
	connectTimeout           time.Duration
	capsuleOnly              bool
	bypass                   []proxyRule
}

// WithProxyOptions validates opts and returns an independently pooled client copy.
func WithProxyOptions[T any](c TypedClient[T], opts ProxyOptions) (TypedClient[T], error) {
	base, ok := c.(*client[T])
	if !ok || base == nil {
		return nil, errors.New("http_client: proxy options require a package client")
	}
	r := base.copy()
	if err := r.configureProxy(opts); err != nil {
		return nil, err
	}
	return r, nil
}

// WithoutProxy returns a direct copy with its original dial settings and a fresh pool.
func WithoutProxy[T any](c TypedClient[T]) (TypedClient[T], error) {
	base, ok := c.(*client[T])
	if !ok || base == nil {
		return nil, errors.New("http_client: direct routing requires a package client")
	}
	r := base.copy()
	r.ownClient()
	r.proxy = nil
	r.proxyErr = nil
	if r.pool != nil {
		r.pool.connectUDP = nil
	}
	r.client.DialTimeout = r.directDial
	return r, nil
}

// configureProxy replaces any previous pool even on failure. The legacy
// WithProxy signature has no error return, so a bad route must fail on use.
func (r *client[T]) configureProxy(opts ProxyOptions) error {
	if r.pool != nil && r.pool.version == HTTP3 {
		// A TCP tunnel cannot carry QUIC. Never silently dial the origin.
		r.ownClient()
		r.proxyErr = errors.New("goyla: HTTP/3 requires a UDP-capable proxy")
		return r.proxyErr
	}
	route, err := newProxyRoute(r._url, opts)
	r.ownClient()
	r.proxy = route
	r.proxyErr = err
	if err != nil {
		r.client.DialTimeout = func(string, time.Duration) (net.Conn, error) { return nil, err }
		return err
	}
	r.client.DialTimeout = r.proxyDial(r.ctx)
	return nil
}

// proxyDial binds tunnel setup to the request owner, including JSONL's own context.
func (r *client[T]) proxyDial(ctx context.Context) fasthttp.DialFuncWithTimeout {
	route, stats, direct := r.proxy, r.stats, r.directDial
	return func(addr string, timeout time.Duration) (net.Conn, error) {
		if route.bypasses(addr) {
			if direct != nil {
				return direct(addr, timeout)
			}
			return fasthttp.DialTimeout(addr, positiveOr(timeout, fasthttp.DefaultDialTimeout))
		}
		conn, err := route.connect(ctx, addr, timeout)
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
}

// newProxyRoute validates configuration without including input URLs in errors.
func newProxyRoute(target *url.URL, opts ProxyOptions) (*proxyRoute, error) {
	if opts.DialTimeout < 0 || opts.ConnectTimeout < 0 || opts.TCPKeepAlive < 0 {
		return nil, errors.New("http_client: negative proxy duration")
	}
	u := opts.URL
	rules := opts.NoProxy
	if opts.FromEnvironment {
		if u != nil {
			return nil, errors.New("http_client: specify either a proxy URL or environment routing")
		}
		env := httpproxy.FromEnvironment()
		var raw string
		switch target.Scheme {
		case "http":
			if env.CGI {
				return nil, errors.New("http_client: HTTP proxy environment is unsafe in CGI")
			}
			raw = env.HTTPProxy
		case "https":
			raw = env.HTTPSProxy
		default:
			return nil, errors.New("http_client: proxy environment requires HTTP or HTTPS")
		}
		var err error
		u, err = url.Parse(raw)
		if err != nil {
			return nil, errors.New("http_client: malformed environment proxy")
		}
		if env.NoProxy != "" {
			rules = append(strings.Split(env.NoProxy, ","), rules...)
		}
	}
	if u == nil || u.Hostname() == "" || u.Opaque != "" {
		return nil, errors.New("http_client: proxy URL requires a host")
	}
	invalidPath := (u.Path != "" && u.Path != "/") || u.RawPath != ""
	hasSuffix := u.RawQuery != "" || u.ForceQuery || u.Fragment != ""
	if invalidPath || hasSuffix {
		return nil, errors.New("http_client: proxy URL must contain only an authority")
	}
	host, err := proxyHost(u.Hostname())
	if err != nil {
		return nil, err
	}
	scheme := strings.ToLower(u.Scheme)
	var port string
	switch scheme {
	case "http":
		port = "80"
	case "https":
		port = "443"
	case "socks5", "socks5h":
		port = "1080"
	default:
		return nil, errors.New("http_client: unsupported proxy scheme")
	}
	if u.Port() != "" {
		if _, _, err := net.SplitHostPort(u.Host); err != nil || !validPort(u.Port()) {
			return nil, errors.New("http_client: invalid proxy port")
		}
		port = u.Port()
	} else if u.Host != u.Hostname() && u.Host != "["+u.Hostname()+"]" {
		return nil, errors.New("http_client: invalid proxy authority")
	}
	if u.User != nil {
		name := u.User.Username()
		password, _ := u.User.Password()
		if name == "" || strings.ContainsAny(name, ":\r\n") || strings.ContainsAny(password, "\r\n") {
			return nil, errors.New("http_client: invalid proxy credentials")
		}
		if strings.HasPrefix(scheme, "socks") && (len(name) > 255 || len(password) == 0 || len(password) > 255) {
			return nil, errors.New("http_client: invalid SOCKS credentials")
		}
	}
	p := &proxyRoute{
		scheme:  scheme,
		address: net.JoinHostPort(host, port),
		user:    u.User,
		network: "tcp4",
		dialer: net.Dialer{
			Timeout:   positiveOr(opts.DialTimeout, fasthttp.DefaultDialTimeout),
			KeepAlive: opts.TCPKeepAlive,
		},
		connectTimeout: positiveOr(opts.ConnectTimeout, DefaultReadTimeout),
	}
	if opts.DualStack {
		p.network = "tcp"
	} else if strings.Contains(host, ":") {
		p.network = "tcp6"
	}
	if scheme == "https" {
		p.tlsConfig = &tls.Config{}
		if opts.TLSConfig != nil {
			p.tlsConfig = opts.TLSConfig.Clone()
		}
		if p.tlsConfig.InsecureSkipVerify {
			return nil, errors.New("http_client: proxy TLS verification is required")
		}
		p.tlsConfig.MinVersion = max(p.tlsConfig.MinVersion, tls.VersionTLS12)
		if p.tlsConfig.MaxVersion != 0 && p.tlsConfig.MaxVersion < p.tlsConfig.MinVersion {
			return nil, errors.New("http_client: incompatible proxy TLS versions")
		}
		if p.tlsConfig.ServerName == "" {
			p.tlsConfig.ServerName = host
		}
		p.tlsConfig.NextProtos = []string{"http/1.1"}
	} else if opts.TLSConfig != nil {
		return nil, errors.New("http_client: proxy TLS configuration requires HTTPS")
	}
	p.bypass, err = parseProxyRules(rules)
	if err != nil {
		return nil, err
	}
	return p, nil
}

// proxyHost normalizes DNS names and IP literals without resolving the target locally.
func proxyHost(host string) (string, error) {
	if ip := net.ParseIP(host); ip != nil {
		return ip.String(), nil
	}
	ascii, err := idna.Lookup.ToASCII(strings.TrimSuffix(host, "."))
	if err != nil || ascii == "" || strings.Contains(ascii, "..") || strings.HasPrefix(ascii, ".") {
		return "", errors.New("http_client: invalid proxy host")
	}
	return strings.ToLower(ascii), nil
}

// validPort accepts only nonzero numeric TCP ports.
func validPort(port string) bool {
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}
