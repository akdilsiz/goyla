package goyla

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"time"
)

// maxSocketQueueSize also bounds metadata for empty messages, which cost no
// payload bytes. Allocate outbound entries only as writes arrive.
const maxSocketQueueSize = 1 << 16

// socketQueue accounts for payloads waiting in both directions. Only the
// supervisor takes writes. A sender may withdraw its own unclaimed entry.
type socketQueue struct {
	mu          sync.Mutex
	bytes       int
	space       chan struct{}
	first, last *queuedWrite
	count       int
	ready       chan struct{}
}

// queuedWrite holds borrowed bytes until the writer claims them or the
// sender removes them. The sender owns its buffer until completion.
type queuedWrite struct {
	prev, next *queuedWrite
	message    socketMessage
	deadline   time.Time
}

// waitForSpace returns a shared wakeup for senders of different sizes.
// Check the budget again after wakeup. The caller holds q.mu.
func (q *socketQueue) waitForSpace() <-chan struct{} {
	if q.space == nil {
		q.space = make(chan struct{})
	}
	return q.space
}

// releaseBytes also wakes count-limited waiters when an empty message leaves.
// The caller holds q.mu.
func (q *socketQueue) releaseBytes(n int) {
	q.bytes -= n
	if q.space != nil {
		close(q.space)
		q.space = nil
	}
}

// deliver waits for both a free incoming slot and sufficient byte credit.
// A single deadline covers all wakeups, including those caused by writes.
func (s *WebSocket) deliver(msg socketMessage, quit <-chan struct{}) error {
	q := &s.queue
	var timeout <-chan time.Time
	for {
		q.mu.Lock()
		if len(msg.data) <= s.options.MaxQueuedBytes-q.bytes {
			select {
			case s.incoming <- msg:
				q.bytes += len(msg.data)
				q.mu.Unlock()
				return nil
			default:
			}
		}
		space := q.waitForSpace()
		q.mu.Unlock()
		if timeout == nil {
			timeout = time.After(s.options.PongTimeout)
		}
		select {
		case <-quit:
			return net.ErrClosed
		case <-timeout:
			return errors.New("goyla: WebSocket reader stalled")
		case <-space:
		}
	}
}

// enqueueWrite uses one deadline for admission and pickup. Taking the entry
// under q.mu transfers responsibility for the result to the writer.
func (s *WebSocket) enqueueWrite(entry *queuedWrite, msg socketMessage, deadline time.Time, timeout <-chan time.Time) error {
	q := &s.queue
	for {
		q.mu.Lock()
		if cause := context.Cause(s.ctx); cause != nil {
			q.mu.Unlock()
			return cause
		}
		if !time.Now().Before(deadline) {
			q.mu.Unlock()
			return os.ErrDeadlineExceeded
		}
		if q.count < s.options.OutgoingQueueSize && len(msg.data) <= s.options.MaxQueuedBytes-q.bytes {
			// Link the caller's existing pool lease instead of allocating a list node.
			*entry = queuedWrite{prev: q.last, message: msg, deadline: deadline}
			if q.last == nil {
				q.first = entry
			} else {
				q.last.next = entry
			}
			q.last = entry
			q.count++
			q.bytes += len(msg.data)
			q.signalWriter()
			q.mu.Unlock()
			break
		}
		space := q.waitForSpace()
		q.mu.Unlock()
		select {
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		case <-timeout:
			return os.ErrDeadlineExceeded
		case <-space:
		}
	}

	var err error
	select {
	case err = <-msg.result:
		return err
	case <-s.ctx.Done():
		err = context.Cause(s.ctx)
	case <-timeout:
		err = os.ErrDeadlineExceeded
	}
	q.mu.Lock()
	if entry.message.result != nil {
		q.remove(entry)
		q.mu.Unlock()
		return err
	}
	q.mu.Unlock()
	// Already claimed: the writer may still be reading the pooled buffer.
	return <-msg.result
}

// signalWriter coalesces wakeups. The queue, not the signal, holds the data.
func (q *socketQueue) signalWriter() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// remove unlinks a pending write in constant time, even on a middle timeout.
// Clear the lease under q.mu before signaling completion or letting the sender
// reuse the buffer. No queue or caller data may survive in the pooled entry.
func (q *socketQueue) remove(entry *queuedWrite) socketMessage {
	if entry.prev == nil {
		q.first = entry.next
	} else {
		entry.prev.next = entry.next
	}
	if entry.next == nil {
		q.last = entry.prev
	} else {
		entry.next.prev = entry.prev
	}
	msg := entry.message
	*entry = queuedWrite{}
	q.count--
	q.releaseBytes(len(msg.data))
	return msg
}

// takeWrite skips expired writes even if their sender has not yet run. A
// stale signal after a withdrawal is harmless. No item is put back on error.
func (s *WebSocket) takeWrite() (socketMessage, bool) {
	q := &s.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.first != nil {
		deadline := q.first.deadline
		msg := q.remove(q.first)
		if !time.Now().Before(deadline) {
			msg.result <- os.ErrDeadlineExceeded
			continue
		}
		if q.first != nil {
			q.signalWriter()
		}
		return msg, true
	}
	return socketMessage{}, false
}

// finishWrites runs after cancellation and the last writer exit. Admission
// checks cancellation under the same lock, so no new entry can be stranded.
func (s *WebSocket) finishWrites() {
	q := &s.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.first != nil {
		msg := q.remove(q.first)
		msg.result <- context.Cause(s.ctx)
	}
}
