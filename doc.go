// Package http_client sends HTTP requests through a reusable fasthttp client
// and decodes JSON replies into Go values.
//
// # Choosing a response model
//
// For RESTful APIs whose response format you control, we recommend [Response]
// as a common envelope for data, messages, field errors and pagination. REST
// does not require a particular JSON schema. Choose the constructor that
// matches the server's response:
//
//   - [NewClient] returns a [Client] that reads the default envelope. To
//     decode only its data field into a struct, use [TypedClient.Copy] and
//     [TypedClient.WithCustomResponse] with a fresh pointer for each request.
//   - [NewClientWithOptions] uses the same envelope with custom timeouts,
//     connection limits or [ConnStats].
//   - [NewClientWithResponse] decodes the entire body into the chosen type.
//     For example, use User for a bare object or []User for an array.
//
// # Making requests
//
// Give the client an absolute base URL without a trailing slash, query or
// fragment. The client appends each path directly, so start paths with a
// slash. Encode query parameters with [net/url.Values.Encode].
//
// Post, Put and Patch accept []byte or nil. Marshal the body before calling
// them. [TypedClient.JSON] and [TypedClient.Binary] set request headers;
// neither encodes the request nor changes how the response is decoded.
//
// Check the Go error first, then the HTTP status, then any application-level
// fields. A non-2xx status alone is not a Go error. Request, transport and
// JSON decoding errors return a nil result and status -1, even if the server
// sent a status before decoding failed. An empty body skips decoding, so a
// successful 204 response need not have [Response.Success] set.
//
// # Client lifetime and retries
//
// Configure the client once. Use a copy for per-request headers, credentials
// or response destinations. Copies initially share the connection pool and
// context. A context deadline applies to all requests, not afresh to each
// one. Cancellation before dispatch prevents the request; cancellation alone
// does not interrupt an in-flight request. Use [Options] for I/O timeouts.
//
// Of the public methods, only Get and Put are eligible for automatic retries
// after retryable connection failures. Timeouts and HTTP status codes do not
// trigger retries. A failed write may still have reached the server.
//
// # TLS and logging
//
// Use HTTPS for credentials. Keep normal certificate and hostname checks
// enabled. [TypedClient.WithFingerprint] can additionally require a specific
// certificate in the server's chain.
//
// Keep verbose mode off for sensitive traffic. It writes up to 4096 bytes of
// each response body directly to standard error, bypassing [Logger]. Even
// with verbose mode off, filter logger arguments before storing them.
package http_client
