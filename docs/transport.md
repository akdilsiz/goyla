# Connections, timeouts and TLS

[Quickstart](../README.md) · [Requests and responses](requests.md)

## Configure a reusable client

Use `NewClient` for defaults. `NewClientWithOptions` accepts the same context,
logger, verbose flag and base URL, followed by `Options`. The following
function uses the imports and `quietLogger` from the [quickstart](../README.md).

```go
// newAPIClient returns a reusable client and its connection counters.
func newAPIClient(ctx context.Context, baseURL string) (httpclient.Client, *httpclient.ConnStats, error) {
	stats := &httpclient.ConnStats{}
	client, err := httpclient.NewClientWithOptions(ctx, quietLogger{}, false, baseURL, httpclient.Options{
		DialTimeout:        2 * time.Second,
		ReadTimeout:        5 * time.Second,
		WriteTimeout:       5 * time.Second,
		MaxConnWaitTimeout: time.Second,
		Stats:              stats,
	})
	if err != nil {
		return nil, nil, err
	}
	return client, stats, nil
}
```

Zero or negative durations keep the default. They do not disable timeouts.

| Option | Default | What it controls |
| --- | --- | --- |
| `ReadTimeout` | 15s | Reading a full response |
| `WriteTimeout` | 15s | Writing a full request |
| `MaxConnWaitTimeout` | 15s | Waiting for a free connection |
| `MaxConnDuration` | 15s | Connection age checked on reuse |
| `MaxIdleConnDuration` | 15s | How long an idle connection stays pooled |
| `DialTimeout` | fasthttp default | Establishing a direct connection |
| `TCPKeepAlive` | fasthttp default | TCP keep-alive period for direct connections |
| `Stats` | `nil` | Optional, concurrency-safe connection counters |

`stats.Opened()` and `stats.Closed()` count connections, not requests. Several
requests can use one connection. `Copy()` initially shares the pool and the
counters. Configure TLS or a proxy once on a dedicated client, then reuse it:
changing either creates a separate underlying client with its own pool.

## Deadlines and retries

The constructor context applies to **every request**, including copies.
A five-second context created at startup expires five seconds after creation,
not five seconds after each request starts. For a long-lived client, use a
lifecycle context and configure the read, write and dial timeouts separately.

A context canceled before dispatch prevents the request. A deadline bounds the
request, but canceling the context alone does not interrupt an ordinary in-flight
fasthttp operation. [StreamJSONL](formats.md) also interrupts
connected reads on cancellation.

- Timeouts are not retried. HTTP status codes such as 429 and 503 do not
  trigger automatic retries either.
- Of the public methods, only `Get` and `Put` are eligible for automatic
  retry after a retryable connection failure, such as a stale pooled socket.
- `Post`, `Patch` and `Delete` are not retried by this policy. Before retrying
  a write yourself, account for the possibility that the server processed it.

## HTTP CONNECT proxy

Pass a validated, non-nil `*url.URL` to `client.Copy().WithProxy(proxyURL)`.
The proxy dialer replaces direct dialing, so `DialTimeout` and `TCPKeepAlive`
from `Options` no longer apply. Connection counting still works. Do not log
proxy credentials.

## Trust a certificate or pin a fingerprint

Use HTTPS. Normal certificate chain and hostname verification are enabled by
default. Choose the operation that matches your goal:

| Goal | Method | Input |
| --- | --- | --- |
| Trust an additional certificate | `WithCertificate(der, false)` | One DER-encoded X.509 certificate, not PEM text |
| Read the same certificate from a stream | `WithCertificateFile(reader, false)` | An `io.Reader`, not a filename |
| Require a specific certificate as well as normal TLS verification | `WithFingerprint(pin)` | Lowercase SHA-256 hex of the full DER certificate, without colons |

Both certificate methods return `(Client, error)`. Check the error before use.
Each call starts from the system trust pool and adds the supplied certificate;
repeated calls do not build a cumulative trust bundle. These methods do not
configure a client key for mutual TLS.

**Keep `insecureSkipVerify` set to `false`.** Setting it to `true` disables
standard chain and hostname verification. Pinning is a separate check, not a
replacement for hostname verification.

Obtain the expected pin from a trusted source before connecting. The pin must
match the leaf certificate or a certificate linked to it by consecutive valid
signatures in the chain sent by the peer. A root omitted by the server cannot
match. The pin is not a public-key hash. An empty string disables pinning;
validate required configuration before constructing the client. Plan for
certificate rotation: one fingerprint is active at a time.

## Logger and verbose output

Pass a non-nil logger implementing `Info`, `Warn` and `Error`, each with the
signature `(service, method string, args ...any)`. The optional `WithIN` method
is used when its return type matches the constructor's logger type. Use a
logger safe for concurrent calls if you share the client.

Keep `verbose` off for sensitive traffic. It writes up to 4,096 bytes of a
legacy buffered response directly to standard error, bypassing the logger.
Explicit response formats, bounded reads and streams skip this output.
The client does not log decoder errors or raw bodies on decode failure.
Returned errors may contain server data, and logger arguments may contain
URLs. Avoid secrets in URLs and filter events before storing them.
