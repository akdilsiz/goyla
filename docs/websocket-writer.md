# WebSocket writer algorithm

[WebSocket guide](websocket.md) · [Queue limits](websocket.md#queue-limits) ·
[Reconnect policy](websocket.md#reconnection-and-delivery)

Many goroutines can call `Write*` on one session. One writer serializes
application messages and scheduled pings on the active connection. Each
caller waits for its own result. **Joining the queue is not a successful
write, and a successful write is not an acknowledgement from the peer.**

## 1. From a call to writer pickup

![Direct handoff, FIFO and withdrawal](diagrams/writer-admission.svg)

[Open the diagram](diagrams/writer-admission.svg) ·
[Edit the Graphviz source](diagrams/writer-admission.dot)

1. **Prepare one message.** Each call borrows a `socketWrite` from `sync.Pool`
   or creates one. It has a buffer, a one-result channel, a reusable timer
   and a queue entry. `WriteBinary` borrows the caller's slice. Do not change
   or reuse that slice until the call returns.
2. **Validate before handoff.** Encoding errors, invalid UTF-8 in text messages
   and oversized payloads fail locally. A message must fit both the message
   limit and `MaxQueuedBytes`. A JSONL batch is one message: if a row fails,
   Goyla does not send the preceding rows.
3. **Start the handoff timer.** Encoding time is not part of this timer.
   `Options.WriteTimeout` defaults to 15 seconds. The same timer covers
   waiting for admission and pickup, including any reconnect delay.
4. **Choose one path.** With `OutgoingQueueSize == 0`, the caller hands the
   message directly to the writer over an unbuffered channel. No queue bytes
   are reserved. A positive size enables the FIFO described below.
5. **Wait for completion.** A caller can withdraw a pending queue entry.
   After pickup only the writer can complete it. The caller must wait even
   if its original timer fires or the session is canceled.

### How the FIFO works

Under the queue lock, `enqueueWrite` checks cancellation, the absolute
handoff deadline, the outgoing slot count and the remaining byte budget.
Unread incoming messages and queued outgoing messages share that budget.
A caller that cannot fit waits for `space`, cancellation or timeout, then
rechecks the conditions before joining. A wakeup does not reserve space.

Admission appends a node to a doubly linked list and charges its payload
bytes. **FIFO starts at admission**, not when a goroutine calls `Write*`.
The `ready` channel holds one wakeup, not the payloads. `takeWrite` removes
expired entries, reports their timeouts and takes the first live entry.
It signals again if more entries remain. An empty wakeup is harmless.

Removing an entry frees its slot and byte credit and wakes space waiters.
This includes withdrawing a timed-out entry from the middle of the list in
constant time. The writer never holds the queue lock during socket I/O.

### When timeout and pickup coincide

The caller and writer use the same lock to decide who owns completion.
This is the timeout or cancellation path for an admitted write:

```text
lock the queue
if the entry is still linked:
    unlink it and release its byte credit
    unlock and return the timeout or cancellation cause
otherwise:
    unlock and wait for the result on this call's channel
```

For example, with an 8-byte budget, an unread 5-byte message leaves 3 bytes.
A 4-byte buffered write waits even if a slot is free. Reading the message
releases the 5 bytes. If the deadline has already passed, the write fails
with `os.ErrDeadlineExceeded` rather than being sent late.

## 2. From pickup to a local result

![Writer loop and reconnect without replay](diagrams/writer-session.svg)

[Open the diagram](diagrams/writer-session.svg) ·
[Edit the Graphviz source](diagrams/writer-session.dot)

`serve` waits for a direct handoff or FIFO signal, a ping tick, the reader
exiting or session cancellation. It does not guarantee priority between
simultaneous events. For a message it has taken, the writer:

1. Checks the session cause again. If canceled, it reports the cause to the
   caller without starting a new socket write.
2. Sets a fresh socket deadline using `Options.WriteTimeout`. Only if that
   succeeds does it call `WriteMessage` once. This is a separate budget, not
   the remaining handoff time.
3. Sends the result to that caller before handling a connection failure.
   A failed write may already have reached the peer. **Goyla never puts it
   back in the queue.**

For example, with a 15-second timeout, pickup after 12 seconds gives the
socket a fresh 15 seconds, not the 3 seconds left on the handoff timer.
`WriteTimeout` is not an end-to-end deadline.

The caller clears the used bytes of its own encoding buffer before returning
`socketWrite` to the pool. It drops buffers with capacity above 64 KiB.
It never clears the caller's binary slice. Releasing queue credit at pickup
is not permission to reuse the payload.

### Disconnect and shutdown

| Event | What happens to writes |
| --- | --- |
| Ping fails or the reader exits | The session closes the transport and waits for the reader to stop before another connection can take over. |
| A transient failure with `AutoReconnect` enabled | Unclaimed calls can wait through backoff. Their original deadlines still apply. The next connection uses the same origin, proxy route, TLS trust and pin. |
| A terminal failure or reconnect disabled | The session records the cause. `finishWrites` unlinks remaining entries and reports that cause. Callers still waiting for admission wake on cancellation. |
| `Close` or a canceled context | No further reconnects. Explicit close attempts a bounded close frame; parent cancellation interrupts socket I/O. A claimed write still waits for its result. |

The initial dial is not retried. Reconnect does not restore subscriptions or
recover messages lost in transit. If delivery matters, use an application
acknowledgement and a message identifier that the peer can deduplicate.

## Implementation and tests

| Concern | Implementation | Regression examples |
| --- | --- | --- |
| Encoding and buffer lifetime | [websocket_messages.go](../websocket_messages.go) | [Write reuse and isolation](../test/websocket_write_test.go) |
| Admission, expiry and ownership | [websocket_queue.go](../websocket_queue.go) | [FIFO, withdrawal and pickup races](../websocket_queue_test.go) |
| Writer loop and reconnect | [websocket.go](../websocket.go) | [Recovery, refusal and shutdown](../test/websocket_queue_test.go) |
