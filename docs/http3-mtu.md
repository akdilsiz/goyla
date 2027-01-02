# HTTP/3 packet sizes: from a 1280-byte path to jumbo frames

[Transport and TLS](transport.md) · [Set up CONNECT-UDP](transport.md#http3-over-connect-udp) ·
[Response limits](formats.md)

A proxy can accept `CONNECT-UDP` and still fail to deliver the first HTTP
response. The reason can be as small as a few dozen bytes: the origin's
first QUIC packet fits on the network, but not inside the proxy's return
HTTP Datagram. A larger `ReadTimeout` cannot make that packet fit.

**Start with the route.** For direct HTTP/3, check the path between the
client and the origin. For MASQUE, check both legs, in both directions.
If the proxy reports a successful CONNECT, check whether the inner QUIC
handshake completed before investigating the application handler.

## What travels on each leg

![Direct HTTP/3 and the two legs of a CONNECT-UDP tunnel](diagrams/http3-mtu.svg)

[Open diagram](diagrams/http3-mtu.svg) · [Graphviz source](diagrams/http3-mtu.dot)

| Route | What the sender must fit | What happens to a large message |
| --- | --- | --- |
| Direct HTTP/3 | QUIC packets in UDP on the origin path | QUIC streams carry the HTTP body across packets. |
| CONNECT-UDP with HTTP Datagrams | A complete inner UDP payload, its context ID and HTTP Datagram framing inside the outer QUIC packet | Each datagram must fit. The sender cannot split one UDP payload into unrelated datagrams. |
| CONNECT-UDP with DATAGRAM capsules | A length-delimited capsule on the CONNECT stream | QUIC can carry the capsule across stream frames. Loss can delay later bytes on that stream. |

The **outer** connection authenticates the proxy. The **inner** connection
still authenticates the origin and applies the configured certificate pin.
They negotiate QUIC versions separately. The proxy sees the target authority
and packet sizes, not the plaintext of the inner HTTP exchange. Changing
carriers inside the same tunnel is different from opening a direct socket.
Goyla never bypasses a configured proxy to recover from an MTU problem.

## Count bytes at the right layer

The IP MTU is the largest IP packet the link can carry without fragmentation.
The path MTU is limited by the smallest usable link along the route. The
outbound and return paths can differ. A local interface configured for 9000
does not establish an end-to-end path MTU of 9000.

For an ordinary UDP packet, subtract the IP header and the 8-byte UDP header.
At IP MTU 1500, IPv4 leaves `1500 - 20 - 8 = 1472` bytes; IPv6 leaves
`1500 - 40 - 8 = 1452`. These are **UDP payload ceilings**, not HTTP body
sizes. IP options, IPv6 extension headers and tunnel overhead can reduce them.
If you start with a tunnel interface's effective MTU, do not subtract the
same tunnel overhead twice.

| IP MTU (bytes) | IPv4 UDP ceiling | IPv6 UDP ceiling | Example to check |
| ---: | ---: | ---: | --- |
| 1280 | 1252 | 1232 | Minimum IPv6 link MTU; little room for encapsulation |
| 1380 | 1352 | 1332 | Reduced tunnel budget |
| 1420 | 1392 | 1372 | VPN path with encapsulation |
| 1492 | 1464 | 1444 | PPPoE-sized path |
| 1500 | 1472 | 1452 | Standard Ethernet IP MTU |
| 2000 | 1972 | 1952 | Small jumbo network |
| 4000 | 3972 | 3952 | Intermediate jumbo network |
| 9000 | 8972 | 8952 | Jumbo-enabled data center |

These eight rows are a sizing and validation checklist, not eight measured
throughput results. VPN overhead depends on configuration. The MTU of an IP
interface is not the size of the entire Ethernet frame on the wire.

### What Goyla actually sends

- **Direct and outer QUIC:** the pinned `quic-go` v0.67.0 driver starts at
  1280 bytes by default. Its packet size limit is 1452 bytes. The usable
  size may be lower depending on the path and peer. A larger NIC MTU does
  not override the driver's limit.
- **Inner QUIC over CONNECT-UDP:** Goyla starts at 1200 bytes and disables
  inner path MTU probing. The inner client cannot independently discover
  how much space the proxy has on its outer connection. This setting does
  not force the origin to send 1200-byte replies.
- **Jumbo frames:** a 9000-byte link can carry smaller packets. This is
  different from transmitting a single 9000-byte QUIC packet. UDP
  segmentation offload (GSO) can batch packets in a larger buffer; a large
  buffer observed on the sender does not prove a jumbo packet was sent.
- **Application limits:** a 16 KiB response does not require a 16 KiB MTU.
  `MaxResponseBytes` and `MaxJSONLLineBytes` bound application data, not
  QUIC packet size. Raising them cannot repair a tunnel handshake.

## What we measured on Linux loopback

We set the loopback interface to each IP MTU in a fresh, isolated Linux
network namespace and checked the value before running the test. The client,
proxy and origin used Go 1.27.5 on Linux amd64 and `quic-go` v0.67.0. Each
cell below reports **IPv4 / IPv6**, in that order. Both tunnel legs used
the same address family and interface MTU.

| IP MTU | Direct HTTP/3 | Datagram with mixed returns | Proxy offers capsules only |
| ---: | :---: | :---: | :---: |
| 1280 | Pass / Pass | **Fail / Fail** | Pass / Pass |
| 1380 | Pass / Pass | Pass / Pass | Pass / Pass |
| 1420 | Pass / Pass | Pass / Pass | Pass / Pass |
| 1492 | Pass / Pass | Pass / Pass | Pass / Pass |
| 1500 | Pass / Pass | Pass / Pass | Pass / Pass |
| 2000 | Pass / Pass | Pass / Pass | Pass / Pass |
| 4000 | Pass / Pass | Pass / Pass | Pass / Pass |
| 9000 | Pass / Pass | Pass / Pass | Pass / Pass |

**46 of 48 cases passed.** Each pass required two distinct POSTs to arrive
once each, two byte-for-byte correct 16 KiB binary responses, one origin
connection and, for a proxied case, one tunnel. The first POST established
the connection; the second used a client copy. The test checked `h3`, TLS
1.3 and no early data at the origin.

The mixed relay accepted HTTP Datagrams from the client. It sent small
replies as datagrams and could put an oversized reply in a capsule. The
capsule-only relay did not negotiate HTTP Datagrams. The proxy used the
driver's default initial packet size with path MTU discovery disabled for
this comparison. This was an isolated test harness, not a physical network
benchmark. In particular, 1380 is the next tested size, not a proven minimum.

### Why the mixed route failed at MTU 1280

On both IP families the proxy accepted one CONNECT, but the origin received
no HTTP request. A separate diagnostic run measured the **outbound** limit:

1. The inner handshake needed a 1200-byte UDP payload.
2. Context ID zero added one byte. HTTP/3 added one more for the first
   request stream, bringing the outer QUIC DATAGRAM payload to 1202 bytes.
3. The driver reported a limit of 1163 bytes for that connection. The
   datagram was rejected locally, before the proxy could forward it.

A proxy that handles large **replies** cannot repair a packet it never
receives. In this setup the capsule-only route worked because the CONNECT
stream could carry the same payload across multiple outer QUIC packets.

### Choose capsules from the client

If the path cannot carry the inner Initial in a datagram, choose
`CapsuleOnly: true` **before** the first request. The proxy must support
DATAGRAM capsules. Use the returned client for the entire operation.

```go
// newCapsuleClient expects an existing HTTP/3 client and an HTTPS proxy URL.
func newCapsuleClient(client goyla.Client, proxyURL *url.URL) (goyla.Client, error) {
	return goyla.WithConnectUDP(client, goyla.ConnectUDPOptions{
		URL:         proxyURL,
		CapsuleOnly: true,
	})
}
```

The option controls only the outer hop. Goyla does not advertise QUIC
DATAGRAM support or HTTP Datagrams to the proxy. The CONNECT stream carries
both directions. The origin still sees HTTP/3 over QUIC, with the same
hostname, trust and pin checks. No second CONNECT or automatic HTTP replay
is added. A proxy that cannot carry capsules is not silently bypassed.

With the default `false`, Goyla prefers HTTP Datagrams when both peers
support them. Use that mode when the path has room and independent packet
delivery matters. Capsules can cross multiple outer packets, but loss on
the ordered CONNECT stream can delay later packets. A different carrier
requires a new client from `WithConnectUDP`; mutating the options after
construction does not change an existing tunnel.

**Separate client opt-in check: 16 of 16 passed.** Unlike the proxy-only
column above, the proxy offered datagrams. With `CapsuleOnly: true`, the
proxy observed no HTTP Datagram advertisement in the client's SETTINGS.
[TestConnectUDPCapsuleOnly](../test/connect_udp_test.go) passed at every MTU
listed above, on IPv4 and IPv6, including 1280. Each case checked two POSTs,
exact 16 KiB replies, reuse of a single tunnel and closure on cancellation.
This is an alternative route configuration, not a correction to the two
failed default-mode measurements.

## Worked example: a proxy accepts CONNECT but the POST never arrives

This separate example concerns the **return** direction. Here 1280 is a
**payload size**, not the configured IP MTU. The proxy received a 1280-byte
UDP payload from the origin during the inner handshake. The outer connection
used its default initial packet size. Here is the return path for the first
CONNECT stream:

| Step | Bytes | Meaning |
| --- | ---: | --- |
| Origin sends a UDP payload | 1280 | Includes the inner QUIC packet, not the outer IP or UDP headers. |
| Proxy prepends context ID 0 | 1281 | The context ID takes one byte in this example. |
| HTTP/3 adds the quarter stream ID | 1282 | The first request stream uses a one-byte identifier. |
| Outer QUIC reports its datagram payload limit | 1243 | The driver's current limit in this run, not a universal MTU constant. |

`1282 > 1243`: the proxy's `SendDatagram` rejected the packet **before it
was queued**. Without a way to return those bytes, the client timed out.
The failure was on the proxy-to-client leg. Reducing the client's outgoing
packet size alone would not change what the origin sent back.

In the positive control, the test proxy handled only that specific size
error by carrying the original context and payload in a single DATAGRAM
capsule on the same CONNECT stream. Smaller packets still traveled as HTTP
Datagrams. Goyla received both, the origin processed exactly one POST, and
one tunnel served it. The test does not retry the HTTP request.

**This is a proxy capability, not an automatic client repair.** Goyla does
not instruct an arbitrary proxy to resend an oversized packet. Its own
outbound path uses HTTP Datagrams when negotiated and capsules otherwise.
An outbound datagram error is returned to the QUIC transport; it does not
switch to a different route. If your relay only forwards datagrams, verify
that its effective payload budget covers the largest return packet, or use
a compatible relay that supports capsule carriage.

## Troubleshoot by phase

| Symptom | Check first | Avoid |
| --- | --- | --- |
| No successful CONNECT | Proxy TLS, `h3`, Extended CONNECT support, the default URI template and the response's `Capsule-Protocol: ?1` | Disabling certificate checks or forwarding origin headers to the proxy |
| CONNECT succeeds but no origin request arrives | Both handshake directions, the proxy's send errors and the complete encapsulated size. For constrained paths, check [client-selected capsules](#choose-capsules-from-the-client). | Treating a proxy 2xx as proof of an origin response |
| Small replies work but larger replies stall | The return path, not just the client's interface; compare the two carriers | Assuming a fixed number of overhead bytes for every connection |
| A long stream stops during silence | Read budget and the peer's idle timer on each hop; compare [timeout semantics](transport.md#deadlines-and-retries) | Treating every timeout as MTU loss |
| A write completes locally but the reply disappears | Whether the origin processed the operation; use an application-level operation ID where available | Blindly retrying a POST or PATCH |

`DialTimeout` covers setup of the proxy, CONNECT and the inner handshake.
`ConnStats.ProxyOpened()` counts established proxied origin connections, not
accepted CONNECT requests or individual packets. A zero count cannot tell
you which earlier phase failed. Keep diagnostics to sizes, timing, negotiated
versions and counts. Do not log URLs, credentials, body bytes or raw errors.

## How to validate a deployment

1. Check the effective IP MTU at both endpoints and on any tunnel interfaces.
   For each relevant row in the table, test IPv4 and IPv6 separately.
2. Compare direct HTTP/3, a datagram-capable proxy and a capsule-capable
   proxy on the same controlled network. Use a separate direct client only
   where direct routing is explicitly allowed, never as a failure fallback.
3. On each route, complete a cold handshake and reuse that connection.
   Verify the negotiated version, exact response bytes and one origin effect
   per logical write. Check that canceling a stream leaves its sibling usable.
4. Distinguish a size rejected locally from an accepted packet lost on the
   path. Test an actual remote peer before claiming hardware interoperability
   or a speedup. Loopback does not reproduce a physical switch, VPN or NIC.

The repository's [CONNECT-UDP tests](../test/connect_udp_test.go) cover the
individual carriers and `TestConnectUDPReturnMTU` covers mixed returns.
[Version tests](../test/protocol_test.go) check direct and tunneled QUIC
versions. [Lifecycle tests](../test/protocol_lifecycle_test.go) cover idle
retirement, backpressure and stream cancellation. These are local tests with
the same driver on both ends, not certification of a third-party proxy.

For the implementation, see [HTTP dispatch](../protocol.go) and
[CONNECT-UDP packet handling](../connect_udp.go). Protocol references:
[QUIC datagram sizes](https://www.rfc-editor.org/rfc/rfc9000#section-14),
[QUIC DATAGRAM frames](https://www.rfc-editor.org/rfc/rfc9221),
[HTTP Datagrams and capsules](https://www.rfc-editor.org/rfc/rfc9297) and
[CONNECT-UDP](https://www.rfc-editor.org/rfc/rfc9298).
