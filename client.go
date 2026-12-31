package http_client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"runtime"
	"sync"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpproxy"
)

var _ Client = (*client[Response])(nil)

// Logger receives client events tagged with a service and method name.
// Supply a non-nil implementation that is safe for concurrent use when
// sharing a client. Arguments can contain full URLs and, if decoding the
// default [Response] fails, the entire response body.
//
// If the logger also implements WithIN(name, version string) L, where L is
// the logger type passed to the constructor, the client uses the logger
// returned by WithIN with the name "go-http-client" and [Version].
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
	contentType        string
	client             *fasthttp.Client
	apiURL             string
	apiToken           string
	apiSecret          string
	certificates       []*x509.Certificate
	insecureSkipVerify bool
	customName         string
	fingerprint        *string
	customBody         interface{}
	stats              *ConnStats

	_url *url.URL
}

// NewClient creates a client for apiURL with the default [Options].
// It returns an error if apiURL cannot be parsed. No request is sent until
// a request method is called.
//
// Pass a non-nil lifecycle context and [Logger]. Set verbose to false to
// avoid printing response bodies to standard error. The same context and
// logger are used by copies of the client.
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

	r.client = &fasthttp.Client{}
	r.client.ReadTimeout = positiveOr(opts.ReadTimeout, DefaultReadTimeout)
	r.client.WriteTimeout = positiveOr(opts.WriteTimeout, DefaultWriteTimeout)
	r.client.MaxConnWaitTimeout = positiveOr(opts.MaxConnWaitTimeout, DefaultMaxConnWaitTimeout)
	r.client.MaxConnDuration = positiveOr(opts.MaxConnDuration, DefaultMaxConnDuration)
	r.client.MaxIdleConnDuration = positiveOr(opts.MaxIdleConnDuration, DefaultMaxIdleConnDuration)
	r.client.ConnPoolStrategy = fasthttp.FIFO
	r.client.DialTimeout = newDialTimeout(opts)
	r.client.RetryIfErr = retryIfNotTimeout

	r.client.Transport = &transport{verbose: r.verbose}
}

// ownClient replaces the fasthttp client with a private copy of its settings.
// Copy() shares the pool on purpose, but proxy/TLS changes must not leak into
// the original or sibling copies.
func (r *client[T]) ownClient() {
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
		contentType:        r.contentType,
		customName:         r.customName,
		fingerprint:        r.fingerprint,
		client:             r.client,
		apiURL:             r.apiURL,
		apiToken:           r.apiToken,
		apiSecret:          r.apiSecret,
		insecureSkipVerify: r.insecureSkipVerify,
		certificates:       r.certificates,
		_url:               r._url,
		customBody:         nil,
		stats:              r.stats,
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

func (r *client[T]) WithProxy(proxyURL *url.URL) TypedClient[T] {
	r.ownClient()

	// fasthttp prefers DialTimeout over Dial, so it is cleared for the proxy dialer to apply.
	r.client.DialTimeout = nil
	r.client.Dial = countDial(r.stats, fasthttpproxy.FasthttpHTTPDialer(proxyURL.String()))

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

// WithCertificateFile reads a DER certificate and configures standard TLS verification.
func (r *client[T]) WithCertificateFile(reader io.Reader, insecureSkipVerify bool) (TypedClient[T], error) {
	ir, err := io.ReadAll(reader)
	if err != nil {
		r.lgr.Error("http_client", "WithCertificateFile", err)
		return nil, err
	}

	cert, err := x509.ParseCertificate(ir)
	if err != nil {
		r.lgr.Error("http_client", "WithCertificateFile", err)
		return nil, err
	}

	r.certificates = append(r.certificates, cert)
	r.insecureSkipVerify = insecureSkipVerify

	pool, err := x509.SystemCertPool()
	if err != nil {
		r.lgr.Error("http_client", "WithCertificate", err)
		return nil, err
	}

	pool.AddCert(cert)

	r.ownClient()
	r.client.TLSConfig = r.tlsConfig(pool)
	r.client.Transport = &transport{verbose: r.verbose}

	return r, nil
}

// WithCertificate adds a DER certificate and configures standard TLS verification.
func (r *client[T]) WithCertificate(raw []byte, insecureSkipVerify bool) (TypedClient[T], error) {
	cert, err := x509.ParseCertificate(raw)
	if err != nil {
		r.lgr.Error("http_client", "WithCertificate", err)
		return nil, err
	}

	r.certificates = append(r.certificates, cert)
	r.insecureSkipVerify = insecureSkipVerify

	pool, err := x509.SystemCertPool()
	if err != nil {
		r.lgr.Error("http_client", "WithCertificate", err)
		return nil, err
	}

	pool.AddCert(cert)

	r.ownClient()
	r.client.TLSConfig = r.tlsConfig(pool)
	r.client.Transport = &transport{verbose: r.verbose}

	return r, nil
}

func (r *client[T]) WithCustomResponse(body interface{}) TypedClient[T] {
	if !r.copied {
		r.lgr.Warn(clientName, "WithCustomResponse", "request not copied")
		r.customBody = nil
		return r
	}

	if reflect.ValueOf(body).Kind() != reflect.Pointer {
		r.lgr.Warn(clientName, "WithCustomResponse", "request not a pointer")
		r.customBody = nil
		return r
	}

	r.customBody = body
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

func (r *client[T]) OTC(session string) TypedClient[T] {
	r.mut.Lock()
	r.headers.Set("x-otc-session", session)
	r.mut.Unlock()
	return r
}

func (r *client[T]) TFA(tfaIdentifier, tfaCode string) TypedClient[T] {
	r.mut.Lock()
	r.headers.Set("x-tfaidentifier", tfaIdentifier)
	r.headers.Set("x-tfacode", tfaCode)
	r.mut.Unlock()
	return r
}

func (r *client[T]) Auth(token, secret string) TypedClient[T] {
	r.mut.Lock()
	r.headers.Set("x-api-token", token)
	r.headers.Set("x-api-secret", secret)
	r.mut.Unlock()

	return r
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

	r.headers.Set("Content-Type", "application/octet-stream; charset=utf-8")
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

	r.headers.Set("Content-Type", "application/json; charset=utf-8")
	if len(headers) > 0 {
		for k, v := range headers[0] {
			r.headers.Set(k, v)
		}
	}

	return r
}

// setBody writes a []byte body; any other type is an error instead of the
// previous panic from an unchecked type assertion.
func setBody(req *fasthttp.Request, body interface{}) error {
	if body == nil {
		return nil
	}

	raw, ok := body.([]byte)
	if !ok {
		return fmt.Errorf("http_client: body must be []byte, got %T", body)
	}

	req.SetBody(raw)

	return nil
}

// Post sends a POST request and decodes the configured response model.
func (r *client[T]) Post(path string, body interface{}) (*T, int, error) {
	var err error

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	req.SetRequestURI(r._url.String() + path)
	req.Header.SetMethod(fasthttp.MethodPost)

	if err = setBody(req, body); err != nil {
		return nil, -1, err
	}

	r.makeHeaders(&req.Header)

	if err = r.do(req, resp); err != nil {
		r.lgr.Error("http_client", "Post", fmt.Errorf("http_client POST: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	rsp, err := r.response(fasthttp.MethodPost, path, resp)
	if err != nil {
		r.lgr.Error("http_client", "Post", fmt.Errorf("http_client POST: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	return rsp, resp.StatusCode(), nil
}

// Put sends a PUT request and decodes the configured response model.
func (r *client[T]) Put(path string, body interface{}) (*T, int, error) {
	var err error

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	req.SetRequestURI(r._url.String() + path)
	req.Header.SetMethod(fasthttp.MethodPut)

	if err = setBody(req, body); err != nil {
		return nil, -1, err
	}

	r.makeHeaders(&req.Header)

	if err = r.do(req, resp); err != nil {
		r.lgr.Error("http_client", "Put", fmt.Errorf("http_client PUT: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	rsp, err := r.response(fasthttp.MethodPut, path, resp)
	if err != nil {
		r.lgr.Error("http_client", "Put", fmt.Errorf("http_client PUT: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	return rsp, resp.StatusCode(), nil
}

// Patch sends a PATCH request and decodes the configured response model.
func (r *client[T]) Patch(path string, body interface{}) (*T, int, error) {
	var err error

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	req.SetRequestURI(r._url.String() + path)
	req.Header.SetMethod(fasthttp.MethodPatch)

	if err = setBody(req, body); err != nil {
		return nil, -1, err
	}

	r.makeHeaders(&req.Header)

	if err = r.do(req, resp); err != nil {
		r.lgr.Error("http_client", "Patch", fmt.Errorf("http_client PATCH: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	rsp, err := r.response(fasthttp.MethodPatch, path, resp)
	if err != nil {
		r.lgr.Error("http_client", "Patch", fmt.Errorf("http_client PATCH: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	return rsp, resp.StatusCode(), nil
}

// Get sends a GET request and decodes the configured response model.
func (r *client[T]) Get(path string) (*T, int, error) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	req.SetRequestURI(r._url.String() + path)
	req.Header.SetMethod(fasthttp.MethodGet)

	r.makeHeaders(&req.Header)

	if err := r.do(req, resp); err != nil {
		r.lgr.Error("http_client", "Get", fmt.Errorf("http_client GET: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	rsp, err := r.response(fasthttp.MethodGet, path, resp)
	if err != nil {
		r.lgr.Error("http_client", "Get", fmt.Errorf("http_client %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	return rsp, resp.StatusCode(), nil
}

// Delete sends a DELETE request and decodes the configured response model.
func (r *client[T]) Delete(path string) (*T, int, error) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	req.SetRequestURI(r._url.String() + path)
	req.Header.SetMethod(fasthttp.MethodDelete)

	r.makeHeaders(&req.Header)

	if err := r.do(req, resp); err != nil {
		r.lgr.Error("http_client", "Delete", fmt.Errorf("http_client DELETE: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	rsp, err := r.response(fasthttp.MethodDelete, path, resp)
	if err != nil {
		r.lgr.Error("http_client", "Delete", fmt.Errorf("http_client DELETE: %s %v", r.apiURL+path, err))
		return nil, -1, err
	}

	return rsp, resp.StatusCode(), nil
}

// response decodes the whole JSON body into a fresh T on every request.
// Only the default envelope has a data target and a synthetic 401 message.
func (r *client[T]) response(method string, path string, resp *fasthttp.Response) (*T, error) {
	var result T
	envelope, standard := any(&result).(*Response)
	if standard && r.customBody != nil {
		envelope.Data = &r.customBody
	}

	body := resp.Body()
	if standard && len(body) > 0 && resp.StatusCode() == fasthttp.StatusUnauthorized {
		envelope.Message = new("unauthorized")
		r.lgr.Error("http_client", "response", fmt.Errorf("response %s: %s", method, r.apiURL+path))
	} else if len(body) > 0 {
		if err := json.Unmarshal(body, &result); err != nil {
			if standard {
				r.lgr.Error("http_client", "response", err, string(body))
			}
			r.lgr.Error("http_client", "response", fmt.Errorf("response %s: %s", method, r.apiURL+path))
			return nil, err
		}
	}

	if resp.StatusCode() >= fasthttp.StatusOK && resp.StatusCode() < fasthttp.StatusMultipleChoices {
		r.lgr.Info("http_client", "response", fmt.Sprintf("Response %s: %s", method, r.apiURL+path))
	}

	return &result, nil
}

func (r *client[T]) makeHeaders(header *fasthttp.RequestHeader) *fasthttp.RequestHeader {
	r.mut.RLock()
	defer r.mut.RUnlock()

	for k, v := range r.headers {
		if len(v) == 0 {
			continue
		}

		header.Set(k, v[0])
		for _, extra := range v[1:] {
			header.Add(k, extra)
		}
	}

	return header
}
