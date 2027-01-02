package goyla

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
)

// TypedClient sends requests to one base URL and returns a fresh *T, the
// HTTP status and an error. See [NewClientWithResponse] for decoding rules.
//
// Configuration methods modify the receiver and return it for chaining.
// Use Copy before changing a shared configuration. Do not reconfigure a
// client while it is serving requests.
type TypedClient[T any] interface {
	// WithProxy routes HTTP/1.1 or HTTP/2 requests through an HTTP, HTTPS,
	// SOCKS5 or SOCKS5H proxy. With HTTP/3 or a nil or invalid URL, subsequent
	// requests fail rather than dialing directly. Use [WithProxyOptions] for immediate
	// validation and [WithoutProxy] for an explicitly direct copy.
	WithProxy(proxyURL *url.URL) TypedClient[T]

	// WithFingerprint requires a lowercase hexadecimal SHA-256 digest of
	// a complete DER certificate, without colons. The pin must match the
	// leaf or an issuer linked to it by consecutive valid signatures in
	// the presented chain. An empty string disables pinning. A new pin
	// replaces the previous one. Pinning supplements normal TLS verification.
	WithFingerprint(fingerprint string) TypedClient[T]

	// WithCertificateFile reads one DER certificate from reader to EOF
	// and applies it as in WithCertificate. The caller owns the reader.
	// Read, certificate parsing and trust pool errors are returned.
	WithCertificateFile(reader io.Reader, insecureSkipVerify bool) (TypedClient[T], error)

	// WithCertificate trusts one additional DER-encoded X.509 certificate,
	// not PEM text. Each call starts with a fresh system trust pool. It
	// returns an error if parsing the certificate or loading the pool fails.
	// Keep insecureSkipVerify false. Both certificate methods reject true
	// for HTTP/2 and HTTP/3. On HTTP/1.1 it disables chain and hostname checks
	// even if a separate pin is configured.
	// If either certificate method fails while restoring verification, this
	// client resumes verification with its previous roots and pin. Existing
	// copies retain their own settings.
	WithCertificate(raw []byte, insecureSkipVerify bool) (TypedClient[T], error)

	// WithCustomResponse binds the data field of [Response] to body.
	// Call it on a fresh copy with a non-nil pointer. The original client
	// and non-pointer targets are rejected with a warning. Do not share a
	// destination across requests. For a different top-level shape,
	// use [NewClientWithResponse] instead.
	WithCustomResponse(body interface{}) TypedClient[T]

	// WithCustomName adds name to the Client and User-Agent headers.
	WithCustomName(name string) TypedClient[T]

	// Copy clones the headers and clears the data destination. It shares
	// the context, logger, connection pool and optional counters. Changing
	// TLS or proxy settings on the copy gives it a separate pool.
	Copy() TypedClient[T]

	// AddRequestHeader sets a header, replacing any previous values.
	AddRequestHeader(key, value string) TypedClient[T]

	// RemoveRequestHeader removes all values for key.
	RemoveRequestHeader(key string) TypedClient[T]

	// JSON sets Content-Type to application/json with the request charset
	// (UTF-8 by default), then
	// applies the first optional header map. It does not change the encoder.
	JSON(headers ...map[string]string) TypedClient[T]

	// Binary sets Content-Type to application/octet-stream with charset=utf-8,
	// then applies the first optional header map. It does not change codecs.
	Binary(headers ...map[string]string) TypedClient[T]

	// Post sends bytes, nil or a value encoded by [Options.RequestFormat].
	// Goyla does not retry POST. A multiplexed transport may recover when
	// the request is known not to have been processed.
	Post(path string, body interface{}) (*T, int, error)

	// Query sends an RFC 10008 QUERY with a Content-Type supplied by the
	// request format or caller. Like Put, it may retry a connection failure.
	Query(path string, body any) (*T, int, error)

	// Put sends the same body types as Post. A retryable connection
	// failure may cause the request to be sent again.
	Put(path string, body interface{}) (*T, int, error)

	// Patch accepts the same body types as Post. It is not retried.
	Patch(path string, body interface{}) (*T, int, error)

	// Get sends a GET without a body. A retryable connection failure may
	// cause the request to be sent again.
	Get(path string) (*T, int, error)

	// Ping sends an HTTP HEAD using the client's context and transport.
	// Pass nil for the base URL, or a string or *string to append a path.
	// A nil *string or empty string also leaves the base URL unchanged.
	// HEAD has no response body. Check the HTTP status, not the model fields.
	// A non-2xx status is returned as received, without falling back to GET.
	Ping(path any) (*T, int, error)

	// Delete sends a DELETE without a body. It is not retried.
	Delete(path string) (*T, int, error)
}

// NewClientWithResponse creates a client that decodes the entire reply
// into T. Specify a value type, not a pointer: the methods already return *T.
// The logger type L is inferred. The other arguments have the same meaning
// as in [NewClientWithOptions]. JSON is the default. For [FormatXML] use a
// custom struct, for [FormatJSONL] a slice, and for [FormatBinary] []byte.
// Invalid format and model combinations return an error before dialing.
//
// A nonempty HTTP 401 response has special handling only when T is [Response]:
// the client sets Message to "unauthorized" instead of decoding the body.
// For other models the client decodes the body even on 401, so
// always check the status. An empty body leaves T at its zero value.
// A decoding failure or a type mismatch returns nil, -1 and the decoding error.
func NewClientWithResponse[T any, L Logger](ctx context.Context, lgr L, verbose bool, apiURL string, opts Options) (TypedClient[T], error) {
	out, err := lookupCharset(opts.RequestCharset)
	if err != nil {
		return nil, err
	}
	in, err := lookupCharset(opts.ResponseCharset)
	if err != nil {
		return nil, err
	}
	f := formats{
		out:      out,
		in:       in,
		request:  opts.RequestFormat,
		response: opts.ResponseFormat,
		maxBytes: opts.MaxResponseBytes,
		maxLine:  opts.MaxJSONLLineBytes,
	}
	if err := validateFormats[T](f); err != nil {
		return nil, err
	}
	if err := f.configureCompression(opts); err != nil {
		return nil, err
	}

	u, err := url.Parse(apiURL)
	if err != nil {
		return nil, err
	}

	var pool *protocolPool
	switch opts.HTTPVersion {
	case 0, HTTP1:
		// Preserve the existing fasthttp path and its lazy URL validation.
		pool = nil
	case HTTP2, HTTP3:
		if u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
			return nil, errors.New("goyla: HTTP/2 and HTTP/3 require an HTTPS origin without userinfo or fragment")
		}
		pool = &protocolPool{version: opts.HTTPVersion, owner: ctx}
	default:
		return nil, errors.New("goyla: unsupported HTTP version")
	}

	// Keep the original logging scope when the logger supports it. WithIN
	// returns the caller's logger type, not this package's Logger interface.
	if scoped, ok := any(lgr).(interface{ WithIN(name, version string) L }); ok {
		lgr = scoped.WithIN(clientName, Version)
	}

	r := &client[T]{
		ctx:     ctx,
		lgr:     lgr,
		verbose: verbose,
		copied:  false,
		headers: make(http.Header),
		formats: f,
		pool:    pool,
		_url:    u,
		stats:   opts.Stats,
	}

	r.init(opts)
	if opts.Proxy != nil {
		if err := r.configureProxy(*opts.Proxy); err != nil {
			return nil, err
		}
	}

	return r, nil
}
