package http_client

import (
	"context"
	"io"
	"net/http"
	"net/url"
)

// TypedClient uses T as the entire response model for all requests.
// Configuration methods and Copy preserve the selected model.
type TypedClient[T any] interface {
	WithProxy(proxyURL *url.URL) TypedClient[T]
	WithFingerprint(fingerprint string) TypedClient[T]
	WithCertificateFile(reader io.Reader, insecureSkipVerify bool) (TypedClient[T], error)
	WithCertificate(raw []byte, insecureSkipVerify bool) (TypedClient[T], error)
	// WithCustomResponse only targets the data field of the default Response.
	WithCustomResponse(body interface{}) TypedClient[T]
	WithCustomName(name string) TypedClient[T]
	Copy() TypedClient[T]
	OTC(session string) TypedClient[T]
	Auth(token, secret string) TypedClient[T]
	AddRequestHeader(key, value string) TypedClient[T]
	RemoveRequestHeader(key string) TypedClient[T]
	JSON(headers ...map[string]string) TypedClient[T]
	Binary(headers ...map[string]string) TypedClient[T]
	Post(path string, body interface{}) (*T, int, error)
	Put(path string, body interface{}) (*T, int, error)
	Patch(path string, body interface{}) (*T, int, error)
	Get(path string) (*T, int, error)
	Delete(path string) (*T, int, error)
}

// NewClientWithResponse creates a client that decodes JSON directly into T.
// Pass a value type, not a pointer: each method returns *T, status and error.
// Options{} keeps the defaults. For T other than Response, a nonempty 401
// body is decoded as T instead of being replaced with a synthetic message.
func NewClientWithResponse[T any, L Logger](ctx context.Context, lgr L, verbose bool, apiURL string, opts Options) (TypedClient[T], error) {
	u, err := url.Parse(apiURL)
	if err != nil {
		return nil, err
	}

	// Keep the original logging scope when the logger supports it. WithIN
	// returns the caller's logger type, not this package's Logger interface.
	if scoped, ok := any(lgr).(interface{ WithIN(name, version string) L }); ok {
		lgr = scoped.WithIN(clientName, Version)
	}

	r := &client[T]{
		ctx:         ctx,
		lgr:         lgr,
		verbose:     verbose,
		copied:      false,
		headers:     make(http.Header),
		contentType: "application/json;charset=utf-8",
		apiURL:      apiURL,
		_url:        u,
		stats:       opts.Stats,
	}

	r.init(opts)

	return r, nil
}
