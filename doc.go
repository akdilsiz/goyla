// Package goyla sends HTTP requests and decodes JSON, JSON Lines, XML or
// binary replies into Go values. The default is HTTP/1.1 via fasthttp.
// Set [Options.HTTPVersion] to [HTTP2] or [HTTP3] for verified HTTPS over
// TCP or QUIC respectively. Neither mode falls back to another protocol.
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
//     Use a struct for XML, a slice for JSON Lines, or []byte for binary data.
//
// # Selecting formats
//
// [Options.RequestFormat] sets Content-Type and encodes Go values. Independently,
// [Options.ResponseFormat] sets Accept and selects the decoder. [WithFormat],
// [WithRequestFormat] and [WithResponseFormat] return configured copies, not
// changes to the original client. An explicit response format requires a
// matching Content-Type on nonempty replies. There is no format guessing.
//
// Use [FormatJSONL] to collect records in a slice, or [StreamJSONL] to process
// each record as it arrives. Streams and explicit formats have a response
// size limit. See [Options] to adjust it and the JSON Lines record limit.
//
// # Character encodings
//
// Prefer UTF-8 for multilingual data. [Options.RequestCharset] converts
// serialized values to an IANA charset. [Options.ResponseCharset] sets an
// expected charset when the server omits it and rejects conflicting HTTP
// declarations. Use [WithCharset], [WithRequestCharset] or [WithResponseCharset]
// for a single client copy. A raw []byte request is already encoded.
//
// Use "us-ascii" for ASCII-only peers. JSON and JSONL escape non-ASCII
// characters, including UTF-16 surrogate pairs for supplementary characters.
// XML uses numeric character references. Binary data is never transcoded.
//
// # Making requests
//
// Give the client an absolute base URL without a trailing slash, query or
// fragment. The client appends each path directly, so start paths with a
// slash. Encode query parameters with [net/url.Values.Encode]. A path may
// not change the scheme, host or port of the configured base URL.
//
// By default, Post, Put and Patch accept []byte or nil. Explicit formats can
// also encode Go values. [TypedClient.JSON] and [TypedClient.Binary] set
// request headers only; they do not select an encoder or decoder.
//
// [TypedClient.Query] sends a safe, idempotent HTTP QUERY (RFC 10008).
// Set a request format or an explicit Content-Type for pre-encoded bytes.
//
// Check the Go error first, then the HTTP status, then any application-level
// fields. A non-2xx status alone is not a Go error. Request, transport and
// decoding errors return a nil result and status -1, even if the server
// sent a status before decoding failed. An empty body skips decoding, so a
// successful 204 response need not have [Response.Success] set.
//
// # Client lifetime and retries
//
// Configure the client once. Use a copy for per-request headers, credentials
// or response destinations. Copies initially share the connection pool and
// context. A context deadline applies to all requests, not afresh to each
// one. Cancellation interrupts HTTP/2 and HTTP/3 requests and [StreamJSONL]
// reads. For ordinary HTTP/1.1 requests it prevents dispatch but does not
// interrupt in-flight I/O. Use [Options] for I/O timeouts.
//
// On HTTP/1.1, Get, Ping (HTTP HEAD), Put and Query are eligible for retries
// after retryable connection failures. Timeouts and HTTP status codes do not
// trigger retries. A failed write may still have reached the server.
//
// # WebSockets
//
// [DialWebSocket] opens a dedicated connection at the client's origin. Use
// [WebSocket] methods to read and write text, binary, JSON, JSON Lines, XML
// or MessagePack messages. The caller must close the session. Reconnection
// is opt-in and does not replay writes or restore application subscriptions.
//
// # Proxy routing
//
// By default no proxy is used and no proxy environment variables are read.
// HTTP/3 rejects TCP proxy settings. Use [WithConnectUDP] for a dedicated
// HTTP/3 MASQUE route. This copy cannot perform a TCP WebSocket upgrade.
// For HTTP/1.1 or HTTP/2, set
// [Options.Proxy] at construction or use [WithProxyOptions] to configure
// a separate client copy. [ProxyOptions.FromEnvironment] opts in to HTTP_PROXY,
// HTTPS_PROXY and NO_PROXY. Explicit bypasses and [WithoutProxy] allow direct
// connections; a failed negotiation never falls back to direct dialing.
//
// HTTPS proxies and HTTPS origins use separate TLS configurations. Prefer an
// HTTPS proxy for credentials. HTTP CONNECT and SOCKS5 authentication do not
// encrypt credentials on the link to the proxy.
//
// # TLS and logging
//
// Use HTTPS for credentials. Keep normal certificate and hostname checks
// enabled. [TypedClient.WithFingerprint] can additionally require a specific
// certificate in the server's chain.
//
// Verbose mode reports buffered response sizes through [Logger] without
// printing bodies to standard error. Filter returned errors before storing
// them: they can contain sensitive details even when client logs do not.
package goyla
