package goyla

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/valyala/fasthttp"
)

var _ Client = (*client[Response])(nil)

// Logger receives client events tagged with a service and method name.
// Supply a non-nil implementation that is safe for concurrent use when
// sharing a client. Request diagnostics exclude URLs, raw errors and bodies.
//
// If the logger also implements WithIN(name, version string) L, where L is
// the logger type passed to the constructor, the client uses the logger
// returned by WithIN with the service name "goyla" and [Version].
type Logger interface {
	// Info reports successful HTTP responses.
	Info(service, method string, args ...any)
	// Warn reports configuration mistakes such as an invalid data target.
	Warn(service, method string, args ...any)
	// Error reports request, certificate and response failures.
	Error(service, method string, args ...any)
}

// Client is a [TypedClient] that returns the default [Response] envelope.
// Create one using [NewClient] or [NewClientWithOptions].
type Client = TypedClient[Response]

type client[T any] struct {
	ctx                context.Context
	lgr                Logger
	mut                sync.RWMutex
	verbose            bool
	copied             bool
	headers            http.Header
	formats            formats
	client             *fasthttp.Client
	pool               *protocolPool
	apiToken           string
	apiSecret          string
	insecureSkipVerify bool
	customName         string
	fingerprint        *string
	customBody         interface{}
	stats              *ConnStats
	directDial         fasthttp.DialFuncWithTimeout
	dialTimeout        time.Duration
	tcpKeepAlive       time.Duration
	proxyErr           error
	proxy              *proxyRoute

	_url *url.URL
}

// NewClient creates a client for apiURL with the default [Options].
// It returns an error if apiURL cannot be parsed. No request is sent until
// a request method is called.
//
// Pass a non-nil lifecycle context and [Logger]. Verbose mode reports the
// response size for buffered requests without logging payloads. Copies use
// the same context and logger.
func NewClient[L Logger](ctx context.Context, lgr L, verbose bool, apiURL string) (Client, error) {
	return NewClientWithOptions(ctx, lgr, verbose, apiURL, Options{})
}

// NewClientWithOptions is like [NewClient] but uses opts to configure the
// connection pool, timeouts and optional counters. Passing [Options]{} is
// equivalent to using [NewClient].
func NewClientWithOptions[L Logger](ctx context.Context, lgr L, verbose bool, apiURL string, opts Options) (Client, error) {
	return NewClientWithResponse[Response](ctx, lgr, verbose, apiURL, opts)
}

// init applies the default headers, pool limits and transport settings.
func (r *client[T]) init(opts Options) {
	identity := clientName + "/" + Version
	r.headers.Set(fasthttp.HeaderUserAgent, fmt.Sprintf("%s (%s;%s)", identity, runtime.GOOS, runtime.GOARCH))
	r.headers.Set(clientHeader, identity)

	r.setFormatHeader(fasthttp.HeaderContentType, r.formats.request)
	r.setFormatHeader(fasthttp.HeaderAccept, r.formats.response)

	r.client = &fasthttp.Client{}
	r.client.ReadTimeout = positiveOr(opts.ReadTimeout, DefaultReadTimeout)
	r.client.WriteTimeout = positiveOr(opts.WriteTimeout, DefaultWriteTimeout)
	r.client.MaxConnWaitTimeout = positiveOr(opts.MaxConnWaitTimeout, DefaultMaxConnWaitTimeout)
	r.client.MaxConnDuration = positiveOr(opts.MaxConnDuration, DefaultMaxConnDuration)
	r.client.MaxIdleConnDuration = positiveOr(opts.MaxIdleConnDuration, DefaultMaxIdleConnDuration)
	r.client.ConnPoolStrategy = fasthttp.FIFO
	// WebSocket TCP dials need the caller context, not just a duration.
	r.dialTimeout = opts.DialTimeout
	r.tcpKeepAlive = opts.TCPKeepAlive
	r.directDial = newDialTimeout(opts)
	r.client.DialTimeout = r.directDial
	r.client.RetryIfErr = retryIfNotTimeout

	r.client.Transport = &transport{verbose: r.verbose, logger: r.lgr}
}

// ownClient replaces the fasthttp client with a private copy of its settings.
// Copy() shares the pool on purpose, but proxy/TLS changes must not leak into
// the original or sibling copies.
func (r *client[T]) ownClient() {
	if r.pool != nil {
		r.pool = &protocolPool{version: r.pool.version, owner: r.pool.owner, connectUDP: r.pool.connectUDP}
	}
	old := r.client
	r.client = &fasthttp.Client{
		ReadTimeout:         old.ReadTimeout,
		WriteTimeout:        old.WriteTimeout,
		MaxConnWaitTimeout:  old.MaxConnWaitTimeout,
		MaxConnDuration:     old.MaxConnDuration,
		MaxIdleConnDuration: old.MaxIdleConnDuration,
		ConnPoolStrategy:    old.ConnPoolStrategy,
		Transport:           old.Transport,
		TLSConfig:           old.TLSConfig,
		Dial:                old.Dial,
		DialTimeout:         old.DialTimeout,
		RetryIfErr:          old.RetryIfErr,
	}
}

// do honors the client context: a canceled context fails fast and a context
// deadline bounds the request (fasthttp cannot abort an in-flight request).
func (r *client[T]) do(req *fasthttp.Request, resp *fasthttp.Response) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}

	if err := r.formats.prepareCompression(req); err != nil {
		return err
	}

	if r.pool != nil {
		return r.sendMultiplexed(req, resp)
	}

	// Read explicitly bounded replies from the wire rather than after buffering.
	if r.formats.response != FormatDefault || r.formats.maxBytes > 0 || r.formats.acceptEncoding != "" {
		resp.StreamBody = true
	}

	if deadline, ok := r.ctx.Deadline(); ok {
		return r.client.DoDeadline(req, resp, deadline)
	}

	return r.client.Do(req, resp)
}

func (r *client[T]) copy() *client[T] {
	return &client[T]{
		ctx:                r.ctx,
		lgr:                r.lgr,
		verbose:            r.verbose,
		copied:             true,
		headers:            r.cloneHeaders(),
		formats:            r.formats,
		customName:         r.customName,
		fingerprint:        r.fingerprint,
		client:             r.client,
		pool:               r.pool,
		apiToken:           r.apiToken,
		apiSecret:          r.apiSecret,
		insecureSkipVerify: r.insecureSkipVerify,
		_url:               r._url,
		customBody:         nil,
		stats:              r.stats,
		directDial:         r.directDial,
		dialTimeout:        r.dialTimeout,
		tcpKeepAlive:       r.tcpKeepAlive,
		proxyErr:           r.proxyErr,
		proxy:              r.proxy,
	}
}

// cloneHeaders returns a private copy of the request headers so copies do not
// share (and race on) the same map.
func (r *client[T]) cloneHeaders() http.Header {
	r.mut.RLock()
	defer r.mut.RUnlock()

	return r.headers.Clone()
}

// tlsConfig attaches the pin to the TLS configuration used for the handshake.
// Pinning is applied only for an explicit WithFingerprint, to keep existing
// consumers (no fingerprint) behaving as before.
func (r *client[T]) tlsConfig(pool *x509.CertPool) *tls.Config {
	cfg := &tls.Config{RootCAs: pool, InsecureSkipVerify: r.insecureSkipVerify}
	if r.fingerprint != nil {
		fingerprint := *r.fingerprint
		cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			return verifyPeer(rawCerts, fingerprint)
		}
	}

	return cfg
}

// WithProxy keeps the original fluent signature. Invalid configuration installs
// a failing dialer, so ignoring the return value cannot cause a direct request.
func (r *client[T]) WithProxy(proxyURL *url.URL) TypedClient[T] {
	// configureProxy preserves the error for the next request.
	_ = r.configureProxy(ProxyOptions{URL: proxyURL})
	return r
}

func (r *client[T]) WithFingerprint(fingerprint string) TypedClient[T] {
	r.fingerprint = &fingerprint
	r.ownClient()
	if r.client.TLSConfig != nil {
		r.client.TLSConfig = r.tlsConfig(r.client.TLSConfig.RootCAs)
	} else {
		r.client.TLSConfig = r.tlsConfig(nil)
	}

	return r
}

// certificateSetupFailed honors a request to restore verification even when
// loading the new certificate fails. Never enable an opt-out on failure.
func (r *client[T]) certificateSetupFailed(method string, insecureSkipVerify bool) {
	if r.insecureSkipVerify && !insecureSkipVerify {
		// An existing connection skips the handshake. Detach this client from
		// the shared pool and keep its last successful roots and pin.
		r.insecureSkipVerify = false
		r.ownClient()
		r.client.TLSConfig = r.tlsConfig(r.client.TLSConfig.RootCAs)
	}

	r.lgr.Error(clientName, method, "certificate setup failed")
}

// WithCertificateFile reads a DER certificate and configures standard TLS verification.
func (r *client[T]) WithCertificateFile(reader io.Reader, insecureSkipVerify bool) (TypedClient[T], error) {
	if r.pool != nil && insecureSkipVerify {
		return nil, errors.New("goyla: HTTP/2 and HTTP/3 require TLS verification")
	}
	ir, err := io.ReadAll(reader)
	if err != nil {
		r.certificateSetupFailed("WithCertificateFile", insecureSkipVerify)
		return nil, err
	}

	cert, err := x509.ParseCertificate(ir)
	if err != nil {
		r.certificateSetupFailed("WithCertificateFile", insecureSkipVerify)
		return nil, err
	}

	pool, err := x509.SystemCertPool()
	if err != nil {
		r.certificateSetupFailed("WithCertificate", insecureSkipVerify)
		return nil, err
	}

	pool.AddCert(cert)

	// Publish the new verification settings only after trust setup succeeds.
	r.insecureSkipVerify = insecureSkipVerify
	r.ownClient()
	r.client.TLSConfig = r.tlsConfig(pool)
	r.client.Transport = &transport{verbose: r.verbose, logger: r.lgr}

	return r, nil
}

// WithCertificate adds a DER certificate and configures standard TLS verification.
func (r *client[T]) WithCertificate(raw []byte, insecureSkipVerify bool) (TypedClient[T], error) {
	if r.pool != nil && insecureSkipVerify {
		return nil, errors.New("goyla: HTTP/2 and HTTP/3 require TLS verification")
	}
	cert, err := x509.ParseCertificate(raw)
	if err != nil {
		r.certificateSetupFailed("WithCertificate", insecureSkipVerify)
		return nil, err
	}

	pool, err := x509.SystemCertPool()
	if err != nil {
		r.certificateSetupFailed("WithCertificate", insecureSkipVerify)
		return nil, err
	}

	pool.AddCert(cert)

	// Publish the new verification settings only after trust setup succeeds.
	r.insecureSkipVerify = insecureSkipVerify
	r.ownClient()
	r.client.TLSConfig = r.tlsConfig(pool)
	r.client.Transport = &transport{verbose: r.verbose, logger: r.lgr}

	return r, nil
}

// WithCustomResponse binds the destination captured at the next request's start.
func (r *client[T]) WithCustomResponse(body interface{}) TypedClient[T] {
	if !r.copied {
		r.lgr.Warn(clientName, "WithCustomResponse", "request not copied")
		body = nil
	} else if reflect.ValueOf(body).Kind() != reflect.Pointer {
		r.lgr.Warn(clientName, "WithCustomResponse", "request not a pointer")
		body = nil
	}

	r.mut.Lock()
	r.customBody = body
	r.mut.Unlock()
	return r
}

// WithCustomName includes the caller name in both client identification headers.
func (r *client[T]) WithCustomName(n string) TypedClient[T] {
	r.mut.Lock()
	defer r.mut.Unlock()

	r.customName = n
	identity := clientName + "/" + r.customName + "/" + Version
	r.headers.Set(fasthttp.HeaderUserAgent, fmt.Sprintf("%s (%s;%s)", identity, runtime.GOOS, runtime.GOARCH))
	r.headers.Set(clientHeader, identity)

	return r
}

func (r *client[T]) Copy() TypedClient[T] {
	return r.copy()
}

func (r *client[T]) AddRequestHeader(key, value string) TypedClient[T] {
	r.mut.Lock()
	r.headers.Set(key, value)
	r.mut.Unlock()

	return r
}

func (r *client[T]) RemoveRequestHeader(key string) TypedClient[T] {
	r.mut.Lock()
	r.headers.Del(key)
	r.mut.Unlock()

	return r
}

func (r *client[T]) Binary(headers ...map[string]string) TypedClient[T] {
	r.mut.Lock()
	defer r.mut.Unlock()

	r.headers.Set(fasthttp.HeaderContentType, "application/octet-stream; charset=utf-8")
	if len(headers) > 0 {
		for k, v := range headers[0] {
			r.headers.Set(k, v)
		}
	}

	return r
}

func (r *client[T]) JSON(headers ...map[string]string) TypedClient[T] {
	r.mut.Lock()
	defer r.mut.Unlock()

	name := r.formats.out.name
	if name == "" {
		name = "utf-8"
	}
	r.headers.Set(fasthttp.HeaderContentType, "application/json; charset="+name)
	if len(headers) > 0 {
		for k, v := range headers[0] {
			r.headers.Set(k, v)
		}
	}

	return r
}

// Post sends a POST request and decodes the configured response model.
func (r *client[T]) Post(path string, body interface{}) (*T, int, error) {
	return r.requestWithBody(fasthttp.MethodPost, "Post", path, body)
}

// Query sends an idempotent HTTP QUERY as defined in RFC 10008.
func (r *client[T]) Query(path string, body any) (*T, int, error) {
	return r.requestWithBody(fasthttp.MethodQuery, "Query", path, body)
}

// Put sends a PUT request and decodes the configured response model.
func (r *client[T]) Put(path string, body interface{}) (*T, int, error) {
	return r.requestWithBody(fasthttp.MethodPut, "Put", path, body)
}

// Patch sends a PATCH request and decodes the configured response model.
func (r *client[T]) Patch(path string, body interface{}) (*T, int, error) {
	return r.requestWithBody(fasthttp.MethodPatch, "Patch", path, body)
}

// requestWithBody uses the same origin, encoding and response path for all
// methods with a payload. Only QUERY requires an explicit media type.
func (r *client[T]) requestWithBody(method, operation, path string, body any) (*T, int, error) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	target, err := r.prepareRequest(req, method, path)
	if err != nil {
		return nil, -1, err
	}

	// RFC 10008 requires an explicit query language. Do not rely on
	// fasthttp's default form content type or infer a type from raw bytes.
	if method == fasthttp.MethodQuery {
		media, _, parseErr := mime.ParseMediaType(string(req.Header.ContentType()))
		if parseErr != nil || !strings.Contains(media, "/") || strings.Contains(media, "*") {
			return nil, -1, errors.New("http_client: QUERY requires a valid Content-Type")
		}
		if f := r.formats.request; f != FormatDefault && !f.accepts(media) {
			return nil, -1, errors.New("http_client: QUERY Content-Type conflicts with request format")
		}
	}

	if err = r.setBody(req, body); err != nil {
		return nil, -1, err
	}

	if err = r.do(req, resp); err != nil {
		r.lgr.Error(clientName, operation, "request failed")
		return nil, -1, err
	}

	rsp, err := r.response(method, target, resp)
	if err != nil {
		return nil, -1, err
	}

	return rsp, resp.StatusCode(), nil
}

// Get sends a GET request and decodes the configured response model.
func (r *client[T]) Get(path string) (*T, int, error) {
	return r.requestWithoutBody(fasthttp.MethodGet, "Get", path)
}

// Ping sends a HEAD request. A nil path leaves the configured base URL intact.
func (r *client[T]) Ping(path any) (*T, int, error) {
	var suffix string
	switch p := path.(type) {
	case nil:
		return r.requestWithoutBody(fasthttp.MethodHead, "Ping", "")
	case string:
		suffix = p
	case *string:
		if p != nil {
			suffix = *p
		}
	default:
		return nil, -1, fmt.Errorf("http_client: ping path must be a string, *string or nil, got %T", path)
	}
	return r.requestWithoutBody(fasthttp.MethodHead, "Ping", suffix)
}

// Delete sends a DELETE request and decodes the configured response model.
func (r *client[T]) Delete(path string) (*T, int, error) {
	return r.requestWithoutBody(fasthttp.MethodDelete, "Delete", path)
}

// requestWithoutBody shares request ownership, transport and response handling
// for methods that take only a path. The operation names the caller in logs.
func (r *client[T]) requestWithoutBody(method, operation, path string) (*T, int, error) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	target, err := r.prepareRequest(req, method, path)
	if err != nil {
		return nil, -1, err
	}

	if err := r.do(req, resp); err != nil {
		r.lgr.Error(clientName, operation, "request failed")
		return nil, -1, err
	}

	rsp, err := r.response(method, target, resp)
	if err != nil {
		return nil, -1, err
	}

	return rsp, resp.StatusCode(), nil
}

// response decodes the whole response body into a fresh T on every request.
// Only the default envelope has a data target and a synthetic 401 message.
func (r *client[T]) response(method string, target any, resp *fasthttp.Response) (*T, error) {
	var result T
	envelope, standard := any(&result).(*Response)
	if standard && target != nil {
		// Each response owns its interface slot, not the caller-provided object.
		envelope.Data = &target
	}

	body, err := r.formats.readBody(resp)
	if err != nil {
		r.lgr.Error(clientName, "response", "response read failed", method, resp.StatusCode())
		return nil, err
	}
	if standard && len(body) > 0 && resp.StatusCode() == fasthttp.StatusUnauthorized {
		envelope.Message = new("unauthorized")
		r.lgr.Error(clientName, "response", "unauthorized", method, resp.StatusCode())
	} else if len(body) > 0 {
		if err := r.decode(body, resp.Header.ContentType(), &result); err != nil {
			// Decoder errors can include arbitrary excerpts of the response.
			r.lgr.Error(clientName, "response", "response decode failed", method, resp.StatusCode())
			return nil, err
		}
	}

	if resp.StatusCode() >= fasthttp.StatusOK && resp.StatusCode() < fasthttp.StatusMultipleChoices {
		r.lgr.Info(clientName, "response", "response", method, resp.StatusCode())
	}

	return &result, nil
}

// prepareRequest checks the exact URI used for dialing before attaching any
// client headers. Keep byte-for-byte path concatenation for existing callers.
func (r *client[T]) prepareRequest(req *fasthttp.Request, method, path string) (any, error) {
	base := r._url
	if base.Hostname() == "" || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, errors.New("http_client: an absolute HTTP or HTTPS base URL is required")
	}
	// At the end of an authority, a suffix must start a path, query or fragment.
	if base.Path == "" && base.RawQuery == "" && !base.ForceQuery && base.Fragment == "" {
		if path != "" && !strings.ContainsRune("/?#", rune(path[0])) {
			return nil, errors.New("http_client: invalid path after base authority")
		}
	}
	req.Header.SetMethod(method)
	req.SetRequestURI(base.String() + path)
	uri := req.URI()
	if string(uri.Scheme()) != base.Scheme || !strings.EqualFold(string(uri.Host()), base.Host) {
		return nil, errors.New("http_client: request origin differs from base URL")
	}

	header := &req.Header
	r.mut.RLock()
	defer r.mut.RUnlock()

	for k, v := range r.headers {
		// Proxy authorization belongs to the CONNECT handshake only.
		if len(v) == 0 || k == fasthttp.HeaderProxyAuthorization {
			continue
		}

		header.Set(k, v[0])
		for _, extra := range v[1:] {
			header.Add(k, extra)
		}
	}

	return r.customBody, nil
}
