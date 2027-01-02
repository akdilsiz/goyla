# Connections, timeouts and TLS

[Quickstart](../README.md) · [Requests and responses](requests.md)

## Choose an HTTP version

`Options.HTTPVersion` selects the transport for every HTTP method, including
`Ping` (HEAD), `Query` and `StreamJSONL`. Goyla does not race transports,
follow redirects or switch protocols on failure. Choose a version supported
by the origin and the network route.

| Option | Connection | Proxy support |
| --- | --- | --- |
| Zero or `goyla.HTTP1` | HTTP/1.1 via `fasthttp`, HTTP or HTTPS | HTTP CONNECT, HTTPS CONNECT, SOCKS5 and SOCKS5H |
| `goyla.HTTP2` | HTTPS over TCP, negotiated `h2` | The same TCP tunnels and explicit bypass rules as HTTP/1.1 |
| `goyla.HTTP3` | HTTPS over QUIC/UDP, TLS 1.3, negotiated `h3` | Direct or [CONNECT-UDP](#http3-over-connect-udp). TCP proxy settings fail rather than being bypassed. |

For VPNs, MASQUE proxies and jumbo-frame networks, see
[HTTP/3 packet sizes and path MTU](http3-mtu.md).

For example, use a lifecycle context and a verified HTTPS origin. Pass
`goyla.HTTP2` instead to require HTTP/2. The client does not try another
protocol if UDP is blocked or the server cannot negotiate the selected one.

```go
// readStatus sends one HEAD request over HTTP/3.
func readStatus(ctx context.Context, logger goyla.Logger, baseURL string) (int, error) {
	life, cancel := context.WithCancel(ctx)
	defer cancel()

	client, err := goyla.NewClientWithOptions(life, logger, false, baseURL, goyla.Options{
		HTTPVersion: goyla.HTTP3,
		DialTimeout: 3 * time.Second,
		ReadTimeout: 5 * time.Second,
	})
	if err != nil {
		return -1, err
	}
	_, status, err := client.Ping("/health")
	return status, err
}
```

For multiple requests, create the client once and cancel its lifecycle
context when the application is done. Configure trust, pins and routing before
starting concurrent requests. Use named fields in `Options` literals.

![HTTP version selection and stream lifetime](diagrams/http-versions.svg)

[Open diagram](diagrams/http-versions.svg) ·
[Graphviz source](diagrams/http-versions.dot)

### HTTP/2 and HTTP/3 behavior

- Use an absolute HTTPS base URL without user information or a fragment.
  Both certificate methods reject `insecureSkipVerify=true`. A fingerprint
  adds a check to normal trust and hostname verification. A failed handshake
  never authorizes a request on a lower protocol.
- The URL determines the authority, not a custom `Host` header. The transport
  owns framing. Do not send connection-specific headers such as `Connection`
  or `Upgrade`. Only Goyla negotiates [HTTP compression](formats.md#http-compression).
- Copies share a pool. Requests can use independent streams on one connection.
  Canceling the context passed to `StreamJSONL` stops that stream, not its
  siblings. Canceling the constructor context stops requests across copies.
  A callback that blocks must still observe its context.
- The response limit applies even with the default JSON model. Zero selects
  16 MiB. On HEAD and 304 responses, the advertised length describes the
  representation, not a body to download. A content coding does not remove
  the decoded byte limit on responses with a payload.
- HTTP/3 starts the origin handshake with QUIC v1 and can negotiate QUIC v2
  with a v2-only peer. Version negotiation happens before the HTTP request:
  it does not replay a POST, enable 0-RTT, or switch away from `h3`.
  A timeout, TLS failure or pin mismatch does not trigger a protocol change.
- HTTP/3 does not use Alt-Svc discovery, HTTP CONNECT or SOCKS as a
  substitute for a UDP tunnel. `WithProxy` cannot
  return an error, so the next request fails. `WithProxyOptions` and the
  constructor report the error immediately.
- `DialWebSocket` still uses a separate HTTP/1.1 upgrade. Choosing HTTP/2 or
  HTTP/3 for HTTP calls does not enable WebSockets over those protocols.
  A CONNECT-UDP copy rejects WebSocket upgrades rather than dialing directly.

### HTTP/3 over CONNECT-UDP

Use `WithConnectUDP` with an HTTP/3 client and the HTTPS authority of an
HTTP/3 MASQUE proxy. The function returns a separate client; it does not
change the original. Treat configuration or connection failure as an error.
Do not retry on the direct client.

```go
// pingThroughProxy requires an HTTP/3 client and an explicit proxy URL.
func pingThroughProxy(client goyla.Client, proxyURL *url.URL) (int, error) {
    tunneled, err := goyla.WithConnectUDP(client, goyla.ConnectUDPOptions{
        URL: proxyURL,
    })
    if err != nil {
        return -1, err
    }
    _, status, err := tunneled.Ping("/health")
    return status, err
}
```

- The proxy must support Extended CONNECT and the RFC 9298 default path
  `/.well-known/masque/udp/{target_host}/{target_port}/`. Supply only its
  HTTPS authority. Custom templates, URL credentials, proxy environment
  variables and bypass rules are not supported by this API.
- The client resolves the proxy, not the target. `ConnectUDPOptions.TLSConfig`
  applies only to the outer TLS 1.3 connection. A successful CONNECT with
  `Capsule-Protocol: ?1` carries UDP context zero in HTTP Datagrams or, when
  datagrams are not negotiated, DATAGRAM capsules on the same stream.
  This is not a fallback to TCP or a direct route.
- On a constrained path, set `CapsuleOnly: true` in `ConnectUDPOptions`
  before connecting. This disables datagram negotiation on the proxy hop
  only. Both directions then use capsules, even with a datagram-capable
  proxy. The default is `false`; an MTU error never changes modes or retries
  a write automatically. See [when to use capsules](http3-mtu.md#choose-capsules-from-the-client).
- The proxy and origin negotiate their QUIC versions independently. A v1
  proxy can carry a v2 origin connection and vice versa. The inner connection
  authenticates the original hostname and checks its optional pin.
  No origin headers are copied into CONNECT. The proxy
  sees the target authority and packet metadata, not the inner HTTP body.
- `DialTimeout` covers proxy setup and the inner handshake. Header-only
  copies reuse the tunnel. A new origin connection gets a new tunnel.
  `ProxyOpened` and `ProxyClosed` track successfully established proxied
  origin connections, not failed setup attempts. `WithoutProxy` explicitly
  returns a direct copy.
- Cancel the client lifecycle context when finished. Cancellation also
  closes the outer hop so a proxy that stops reading capsules cannot hold
  the inner send queue open. To interrupt just one JSONL request, cancel
  its stream context instead. This preserves the shared tunnel.
- `ProxyClosed()` counts local outer connection closures. It can lag
  `Closed()` during [normal tunnel retirement](#how-a-connect-udp-tunnel-closes).
  Neither counter proves that a server received a packet or processed a write.
- The inner connection uses 1200-byte initial packets without path MTU
  probing. The proxy path must have room for encapsulation in both directions.
  The virtual packet connection cannot tune kernel UDP buffers; quic-go may
  emit a one-time buffer warning.

If CONNECT succeeds but the origin never receives a request, check both
[the outbound limit at IP MTU 1280](http3-mtu.md#why-the-mixed-route-failed-at-mtu-1280)
and [the return path for a 1280-byte UDP payload](http3-mtu.md#worked-example-a-proxy-accepts-connect-but-the-post-never-arrives).
These failures occur on different senders. A longer timeout does not make
an oversized datagram fit.

### How a CONNECT-UDP tunnel closes

When the pool retires an idle connection, the inner QUIC client queues a
`CONNECTION_CLOSE` packet. Closing the proxy connection at the same instant
can discard that packet. On a normal local `H3_NO_ERROR` close, Goyla
therefore gives the relay **up to 250 ms** to forward it. The wait runs on
the retiring tunnel, not on a new request. It does not extend a request's
deadline or make the retiring connection available for reuse.

![Stream cancellation, immediate abort and normal retirement](diagrams/connect-udp-close.svg)

[Open diagram](diagrams/connect-udp-close.svg) ·
[Graphviz source](diagrams/connect-udp-close.dot)

| Event | What happens to the tunnel |
| --- | --- |
| Normal close using capsules | A stream FIN follows the last capsule in order. A busy writer or failed FIN ends the attempt rather than blocking shutdown. A peer that never finishes cannot extend the wait. |
| Normal close using HTTP Datagrams | The stream stays open during the grace period because a stream FIN could overtake the last datagram. |
| Client lifecycle canceled | Goyla closes the outer connection without waiting for the grace period, including when the proxy stops reading. |
| One JSONL request canceled | Only that request stops. Other streams retain the shared connection. |
| Remote close or transport failure | No extra drain period is added. |

A grace period is not a delivery guarantee. Packet loss or an early relay
shutdown can still leave the origin waiting for its own idle timeout.
`TestConnectUDPIdleClose` in the [tunnel tests](../test/connect_udp_test.go)
checks the close code observed by a local origin as well as local cleanup.
`TestConnectUDPStalledWriter` checks immediate cancellation separately.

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
		MaxConnWaitTimeout: 3 * time.Second,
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
| `MaxConnDuration` | 15s | HTTP/1.1 connection age checked on reuse |
| `MaxIdleConnDuration` | 15s | How long an idle connection stays pooled |
| `DialTimeout` | fasthttp default | Direct dial, or CONNECT-UDP setup including the inner handshake |
| `TCPKeepAlive` | Dialer default | Direct TCP connections only, not QUIC |
| `Stats` | `nil` | Optional, concurrency-safe connection counters |

`stats.Opened()` and `stats.Closed()` count connections, not requests. Several
requests can use one connection. `Copy()` initially shares the pool and the
counters. Configure TLS or a proxy once on a dedicated client, then reuse it:
changing either creates a separate underlying client with its own pool.
For HTTP/3, these counters track established QUIC connections and their
closure, not UDP packets or individual streams.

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

For HTTP/2 and HTTP/3, `MaxConnWaitTimeout` bounds the caller's wait for a
connection, including time spent waiting for a dial. A shorter wait can end
one request while a shared dial continues. `WriteTimeout` starts when the
transport selects a connection. For HTTP/3 this includes waiting for the
peer to grant a request stream. `ReadTimeout` runs from request write
completion or early response headers through the body, not per record.
The caller's earlier context deadline still wins.

For HTTP/3, `MaxIdleConnDuration` starts when the last request in the pool
finishes, including its response body. A quiet active stream is not an empty
pool. The QUIC inactivity timeout also accounts for the read, write and dial
budgets. The peer can still enforce a shorter timeout on either hop.

For a direct origin or a CONNECT-UDP proxy with multiple addresses, the
client tries addresses in resolver order within one `DialTimeout`. A silent
address gets a share of the remaining time. Another address can be tried
before sending HTTP data, not after a certificate, pin or protocol failure.
The original hostname remains the TLS identity. Inside CONNECT-UDP the
proxy still resolves the target.

Goyla does not add a replay loop to these transports. A driver can retry an
unprocessed request, for example when a connection can no longer accept a
new stream.

For HTTP/3, distinguish three cases with the current quic-go driver:

- If no request stream could be opened, the driver can move the unsent
  request to a new connection, even for a POST. An accepted stream can
  finish on the old connection during GOAWAY.
- `H3_REQUEST_REJECTED` means the peer explicitly declined processing.
  The driver can try once more with an empty body or a body it can recreate.
  Goyla makes PUT and QUERY bodies reproducible, not nonempty POST or PATCH
  bodies. A second refusal stops the attempt.
- A lost response is not a refusal. A POST or PATCH may already have taken
  effect. Do not assume that a transport error makes a manual retry safe.

Canceling the client lifecycle context also closes QUIC connections no
longer selected for reuse. Canceling an individual `StreamJSONL` call does
not cancel a shared dial needed by another request.

The HTTP/1.1 retry policy is:

- Timeouts are not retried. HTTP status codes such as 429 and 503 do not
  trigger automatic retries either.
- `Get`, `Ping` (HTTP HEAD), `Put` and `Query` are eligible for automatic
  retry after a retryable connection failure, such as a stale pooled socket.
- `Post`, `Patch` and `Delete` are not retried by this policy. Before retrying
  a write yourself, account for the possibility that the server processed it.

## Proxy routing

Direct connections are the default. For HTTP/1.1 and HTTP/2, use `Options.Proxy`
to set a proxy or `WithProxyOptions` to create a separate pool without changing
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

**Keep `insecureSkipVerify` set to `false`.** HTTP/2 and HTTP/3 reject `true`.
On HTTP/1.1 it disables standard chain and hostname verification. Pinning is
an additional check, not a replacement for hostname verification.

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
