# WebSockets

[Requests](requests.md) · [Transport and TLS](transport.md) ·
[Writer algorithm and diagrams](websocket-writer.md)

Use `goyla.DialWebSocket` with a client from one of Goyla's constructors.
An HTTPS base URL opens a secure WebSocket (WSS). HTTP opens WS; use it
only on an isolated test network. A base path of `/api` and a suffix of
`/events` produce `/api/events`. The suffix cannot change the host or port.

## Exchange a message

The following function expects a peer that echoes JSON. The context covers
both the handshake and the lifetime of the session. Pass an application
context with a deadline appropriate for the exchange.

```go
package example

import (
	"context"

	"github.com/akdilsiz/goyla"
)

// Event is the complete message, not a field in an HTTP response envelope.
type Event struct {
	Name string `json:"name"`
}

// Echo sends an event and reads one reply from a JSON echo endpoint.
func Echo(ctx context.Context, client goyla.Client) (Event, error) {
	ws, err := goyla.DialWebSocket(ctx, client, "/events", goyla.WebSocketOptions{})
	if err != nil {
		return Event{}, err
	}
	defer ws.Close()

	if err := ws.WriteJSON(Event{Name: "Bilge"}); err != nil {
		return Event{}, err
	}
	var reply Event
	if err := ws.ReadJSON(&reply); err != nil {
		return Event{}, err
	}
	return reply, nil
}
```

## Choose the message format

Each call exchanges **one WebSocket message**, not one network frame. The
peer must agree on the format. No envelope, type prefix or format detection
is added. HTTP request and response codecs do not select a WebSocket codec.

| Payload | Write | Read | Wire type |
| --- | --- | --- | --- |
| UTF-8 text | `WriteText(text)` | `text, err := ws.ReadText()` | Text |
| Raw bytes | `WriteBinary(data)` | `data, err := ws.ReadBinary()` | Binary |
| JSON value | `WriteJSON(value)` | `ReadJSON(&value)` | Text |
| JSON Lines batch | `WriteJSONL(rows)` | `ReadJSONL(&rows)` | Text |
| XML document | `WriteXML(value)` | `ReadXML(&value)` | Text |
| MessagePack value | `WriteMsgpack(value)` | `ReadMsgpack(&value)` | Binary |

Text messages must be UTF-8. A read with the wrong wire type consumes that
message and returns an error. Read structured data into a non-nil pointer.
Discard the result if decoding fails. For JSON Lines, send a slice or array
and receive into a slice. Records use LF or CRLF; the last record may omit
the delimiter. A batch is decoded within one message, never across messages.
The destination slice is replaced only on success.

## Connection lifecycle

- The connection uses a snapshot of the client's headers, TLS trust, pin and
  proxy route. Configure the client before dialing. Host, upgrade, framing
  and proxy authorization headers are not copied into the origin handshake.
  Use WSS for sensitive traffic. Treat returned errors as sensitive.
- `WebSocketOptions.HandshakeTimeout` defaults to 15 seconds per attempt.
  `PingInterval` defaults to 10 seconds and must be shorter than `PongTimeout`
  (30 seconds by default). The client processes control frames automatically.
- `Options.MaxResponseBytes` bounds each message in either direction (16 MiB
  by default). `Options.MaxJSONLLineBytes` bounds each JSON Lines record
  (1 MiB by default). These are wire limits, not memory allocation limits.
- Use one application reader and drain messages promptly. Goyla serializes
  writes. [Queue limits](#queue-limits) apply to the session, not to a single
  connection attempt.
- Cancel either context or call `Close` to stop. Explicit close attempts a
  normal close frame and waits for the local reader to exit, not for a peer
  acknowledgement. Repeated calls are safe.

## Queue limits

By default, Goyla buffers one unread message and hands each write directly to
its single writer. To absorb short bursts, pass named options when dialing.
For example, replace the dial in `Echo` with:

```go
ws, err := goyla.DialWebSocket(ctx, client, "/events", goyla.WebSocketOptions{
	IncomingQueueSize: 8,
	OutgoingQueueSize: 4,
	MaxQueuedBytes:    8 << 20, // 8 MiB shared by both directions
})
```

| Field | Zero value | Positive value |
| --- | --- | --- |
| `IncomingQueueSize` | One slot | Maximum number of complete unread messages |
| `OutgoingQueueSize` | No outgoing buffer | Maximum number of writes queued for pickup |
| `MaxQueuedBytes` | Larger of 32 MiB and the configured message limit | Combined payload bytes of unread messages and queued writes |

Both queue sizes accept 0 through 65,536. A negative byte budget is invalid.
Goyla rejects invalid settings before dialing. Each message must fit both
`Options.MaxResponseBytes` and the queue budget, even with direct handoff.
In the example, one 8 MiB message can use the entire budget. The budget does
not cover in-flight I/O, queue metadata or buffers held by callers waiting
for admission. Limit concurrent callers separately.

- **Reading:** delivery waits for both a free slot and enough bytes. If it
  cannot proceed within `PongTimeout`, the session ends with a stalled-reader
  error. Reading a message frees its budget even if its type is wrong.
- **Writing:** buffered writes enter a FIFO. Order is determined by admission,
  not by which goroutine calls first. `Options.WriteTimeout` covers waiting for
  space and writer pickup together, including time spent reconnecting. A write
  that expires before pickup returns `os.ErrDeadlineExceeded` and is not sent.
- **After pickup:** the writer releases the queue budget and uses a separate
  `Options.WriteTimeout` for socket I/O. The caller waits for the result, not
  just a place in the queue. Do not reuse the input buffer before the call
  returns. Success means a local write, not a peer acknowledgement.
- **Shutdown:** `Close`, cancellation or a terminal error wakes blocked and
  queued writers. Reads can drain already buffered messages before returning
  the terminal error.

See the [writer algorithm](websocket-writer.md) for the two write paths,
what happens when a timeout races with pickup, and when buffers can be reused.

## Reconnection and delivery

Enable retries with `goyla.WebSocketOptions{AutoReconnect: true}`. The first
handshake is synchronous and is never retried. After a successful connection,
the session joins the old reader before dialing again. Each attempt uses the
original endpoint, headers, proxy route, TLS trust and pin. Changing the HTTP
client later does not refresh a session's credentials. Close and dial a new
session to apply new settings.

| Event | Behavior with automatic reconnect enabled |
| --- | --- |
| Network error, missed pong, interrupted handshake or abnormal disconnect | Retry with backoff. |
| Going away (1001), service restart (1012), try again later (1013) | Retry with backoff. |
| Normal closure (1000), protocol, policy, size or application close | End the session and return the error. |
| Temporary proxy DNS error, DNS timeout or transient proxy TCP failure | Retry through the same proxy. Never switch to a direct connection. |
| Proxy name not found or other permanent DNS error | Stop. Correct the proxy configuration before dialing again. |
| Transport loss before the first byte of an HTTP CONNECT reply | Retry through the same proxy. A partial or malformed reply is not a retry signal. |
| Invalid proxy configuration or a rejected CONNECT | Stop. Only an explicit route change can select a direct connection. |
| HTTP upgrade rejection, including redirects, 401, 429 or 503 | Stop even if reading the error body times out. Never follow a redirect. |
| Certificate verification or pin mismatch | Stop before sending the upgrade to that peer. |
| Caller cancellation, client cancellation or `Close` | Stop waiting or dialing; do not start another connection. |

An attempt timeout before the server sends a response is different from a
rejection. During reconnect, a timeout without a response can be retried.
Canceling the session also interrupts direct TCP setup when connection
counters, dial options or an explicit proxy bypass are in use. A positive
`Options.DialTimeout` can shorten the direct TCP phase. With no explicit
TCP timeout, the handshake timeout and context deadline bound that phase.

Retries start at 100 ms and double up to 25 seconds. A short-lived upgrade
does not reset the delay. After a connection lasts at least `PongTimeout`,
the next outage starts at 100 ms again. Use a context deadline to bound the
session: there is no fixed attempt count.

A read may wait through a reconnect. Complete messages already received are
delivered in order. Data lost during a disconnect cannot be recovered by the
transport. Pending writes can proceed after recovery if their handoff deadline
has not expired. Once a write has started, its delivery may be uncertain even
if it returns an error. Goyla never replays that write.

Reconnection does not restore application subscriptions. If your protocol
requires login, resubscription or a replay cursor on each connection, leave
`AutoReconnect` disabled and explicitly redial after handling the error.
