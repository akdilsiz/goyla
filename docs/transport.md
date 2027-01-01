# Connections, timeouts and TLS

[Quickstart](../README.md) · [Requests and responses](requests.md)

## Configure a reusable client

Use `NewClient` for defaults. `NewClientWithOptions` accepts the same context,
logger, verbose flag and base URL, followed by `Options`. The following
function uses the imports and `quietLogger` from the [quickstart](../README.md).

```go
// newAPIClient returns a reusable client and its connection counters.
func newAPIClient(ctx context.Context, baseURL string) (goyla.Client, *goyla.ConnStats, error) {
	stats := &goyla.ConnStats{}
	client, err := goyla.NewClientWithOptions(ctx, quietLogger{}, false, baseURL, goyla.Options{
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

A direct `DialTimeout` cannot extend a shorter request deadline.
A context canceled before dispatch prevents the request. A deadline bounds the
request, but canceling the context alone does not interrupt an ordinary in-flight
fasthttp operation. [StreamJSONL](formats.md) also interrupts
connected reads on cancellation.

- Timeouts are not retried. HTTP status codes such as 429 and 503 do not
  trigger automatic retries either.
- `Get`, `Ping` (HTTP HEAD), `Put` and `Query` are eligible for automatic
  retry after a retryable connection failure, such as a stale pooled socket.
- `Post`, `Patch` and `Delete` are not retried by this policy. Before retrying
  a write yourself, account for the possibility that the server processed it.

## Proxy routing

Direct connections are the default. Use `Options.Proxy` to set a proxy for
all calls, or `WithProxyOptions` to create a separate pool without changing
the original client. Both validate configuration before dialing.

```go
proxied, err := goyla.WithProxyOptions(client, goyla.ProxyOptions{
    URL:            proxyURL,
    DialTimeout:    3 * time.Second,
    ConnectTimeout: 5 * time.Second,
    TCPKeepAlive:   30 * time.Second,
    DualStack:      true,
})
if err != nil {
    return err
}
resp, status, err := proxied.Get("/users/42")
```

`proxyURL` is a `*url.URL`. Supply an absolute proxy URL with a host and no
query, fragment or path other than `/`. Include optional credentials via
`url.UserPassword`. Never log the URL or place proxy credentials in request
headers. The client reserves `Proxy-Authorization` for proxy negotiation.

| Scheme | Default port | Connection to the proxy |
| --- | --- | --- |
| `http` | 80 | HTTP CONNECT with optional Basic authentication |
| `https` | 443 | Verified TLS, then HTTP CONNECT with optional Basic authentication |
| `socks5`, `socks5h` | 1080 | SOCKS5 with optional username/password authentication; destination hostnames travel to the proxy |

**Only HTTPS encrypts the connection to the proxy.** HTTPS at the destination
alone cannot protect credentials sent to a plaintext proxy. A proxy must
permit CONNECT even for HTTP destinations. `ProxyOptions.TLSConfig` configures
only the HTTPS proxy. It must verify the certificate and use TLS 1.2 or newer.
Origin trust and pinning still apply independently inside the tunnel.

- The proxy TCP dial defaults to 3 seconds. Proxy TLS and negotiation share
  a separate 15-second default budget. Earlier context deadlines win.
  Canceling the client context interrupts setup, as does canceling a JSONL
  stream during its own setup. Ordinary in-flight response reads retain their
  existing timeout behavior.
- Use `ProxyOptions.DualStack` for proxy hostnames with IPv4 and IPv6
  addresses. Explicit IPv6 addresses must be bracketed in URLs.
- Set `FromEnvironment: true` **instead of** `URL` to read `HTTP_PROXY` or
  `HTTPS_PROXY` according to the target scheme, plus `NO_PROXY`. Lowercase
  names are supported. Values are read at configuration time. A missing or
  invalid selected proxy fails configuration. CGI HTTP proxy settings are
  refused. No environment variable is consulted for a direct client.
- `NoProxy` accepts hostnames, literal IP addresses, CIDRs and `*`. A plain
  domain includes its subdomains; `.example.org` matches subdomains only.
  Hostnames and IPs may include a port. CIDRs apply to literal addresses, not
  DNS results. Loopback traffic is not exempt unless explicitly matched.
- `client.Copy().WithProxy(proxyURL)` reports invalid proxy settings on the
  next request. Use `WithProxyOptions` to validate settings immediately or
  `WithoutProxy` for a direct copy with the original dial settings.
- `ConnStats.Opened()` and `Closed()` include direct and tunneled connections.
  `ProxyOpened()` and `ProxyClosed()` count the subset of established tunnels,
  not individual requests. Failed negotiations are not counted as open.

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

If you disabled verification, passing `false` to either certificate method
restores it even if the update fails. On failure, the client stops reusing
unverified connections, keeps its previous trust roots and pin, and does not
add the new certificate. The method returns `nil` and the error. Existing
copies are unaffected. Handle the error before sending another request.

Obtain the expected pin from a trusted source before connecting. The pin must
match the leaf certificate or a certificate linked to it by consecutive valid
signatures in the chain sent by the peer. A root omitted by the server cannot
match. The pin is not a public-key hash. An empty string disables pinning;
validate required configuration before constructing the client. Plan for
certificate rotation: one fingerprint is active at a time.

## Logger and verbose output

Pass a non-nil logger implementing `Info`, `Warn` and `Error`, each with the
signature `(service, method string, args ...any)`. The service name is `goyla`,
including when you use `WithCustomName`. If the optional `WithIN` method
returns the same logger type passed to the constructor, Goyla uses the logger
returned by `WithIN("goyla", goyla.Version)`. Use a logger safe for concurrent
calls if you share the client.

Verbose mode sends the method, status and buffered byte count to `Logger.Info`.
It does not print response bodies to standard error or read bounded or streamed
responses for diagnostics. Request logs omit URLs, response bodies and raw
errors. Returned errors can contain sensitive details; filter them before
storage.
