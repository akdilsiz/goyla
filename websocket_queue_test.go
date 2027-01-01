package goyla

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

// TestSocketQueueOwnership checks the interval between pickup and write
// completion. The caller must not recycle its data when its timer fires there.
func TestSocketQueueOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		s := &WebSocket{ctx: ctx, options: WebSocketOptions{OutgoingQueueSize: 2, MaxQueuedBytes: 4}}
		s.queue.ready = make(chan struct{}, 1)
		msg := socketMessage{data: []byte("Alp"), result: make(chan error, 1)}
		returned := make(chan error, 1)
		timer := time.NewTimer(time.Second)
		go func() { returned <- s.enqueueWrite(&queuedWrite{}, msg, time.Now().Add(time.Second), timer.C) }()
		<-s.queue.ready
		claimed, ok := s.takeWrite()
		if !ok || string(claimed.data) != "Alp" || s.queue.bytes != 0 {
			t.Fatal("incorrect payload or accounting at pickup")
		}
		// Advance virtual time past the handoff deadline while the writer owns data.
		<-time.After(2 * time.Second)
		cancel(net.ErrClosed)
		synctest.Wait()
		select {
		case <-returned:
			t.Fatal("buffer returned while write still in progress")
		default:
		}
		failure := errors.New("synthetic write failure")
		claimed.result <- failure
		if err := <-returned; !errors.Is(err, failure) {
			t.Fatalf("got %v, want original write failure", err)
		}
	})
}

// TestSocketQueueFIFO checks ordering, budget release and a missed timer
// notification. Writer-side expiration must work without sender scheduling.
func TestSocketQueueFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		s := &WebSocket{ctx: ctx, options: WebSocketOptions{OutgoingQueueSize: 3, MaxQueuedBytes: 6}}
		s.queue.ready = make(chan struct{}, 1)
		var done [4]chan error
		for i, text := range []string{"a", "bb", "ccc", "d"} {
			done[i] = make(chan error, 1)
			deadline := time.Now().Add(time.Minute)
			if i == 0 {
				deadline = time.Now().Add(time.Second)
			}
			msg := socketMessage{data: []byte(text), result: make(chan error, 1)}
			go func() { done[i] <- s.enqueueWrite(&queuedWrite{}, msg, deadline, nil) }()
			synctest.Wait()
		}
		if s.queue.bytes != 6 || s.queue.count != 3 {
			t.Fatal("queue did not enforce the limits")
		}
		<-time.After(2 * time.Second)
		for _, text := range []string{"bb", "ccc", "d"} {
			<-s.queue.ready
			msg, ok := s.takeWrite()
			if !ok || string(msg.data) != text {
				t.Fatalf("got %q, want %q", msg.data, text)
			}
			msg.result <- nil
			synctest.Wait()
		}
		for i, result := range done {
			err := <-result
			if (i == 0 && !errors.Is(err, os.ErrDeadlineExceeded)) || (i != 0 && err != nil) {
				t.Fatalf("write %d result: %v", i, err)
			}
		}
		if _, ok := s.takeWrite(); ok || s.queue.bytes != 0 {
			t.Fatal("stale data or byte credit after draining")
		}
	})
}

// TestSocketQueueWithdraw checks arbitrary removals without relying on timer
// scheduling. Both surviving neighbors must be usable after the middle expires.
func TestSocketQueueWithdraw(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		s := &WebSocket{ctx: ctx, options: WebSocketOptions{OutgoingQueueSize: 3, MaxQueuedBytes: 3}}
		s.queue.ready = make(chan struct{}, 1)
		var entries [3]queuedWrite
		var results [3]chan error
		expire := make(chan time.Time, 1)
		for i := range entries {
			results[i] = make(chan error, 1)
			msg := socketMessage{data: []byte{byte(i)}, result: make(chan error, 1)}
			var timeout <-chan time.Time
			if i == 1 {
				timeout = expire
			}
			go func() { results[i] <- s.enqueueWrite(&entries[i], msg, time.Now().Add(time.Minute), timeout) }()
			synctest.Wait()
		}
		expire <- time.Now()
		if err := <-results[1]; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("got %v, want timeout", err)
		}
		for _, i := range []int{0, 2} {
			<-s.queue.ready
			msg, ok := s.takeWrite()
			if !ok || msg.data[0] != byte(i) {
				t.Fatalf("lost neighbor %d", i)
			}
			msg.result <- nil
			if err := <-results[i]; err != nil {
				t.Fatal(err)
			}
		}
		for i, entry := range entries {
			if entry.prev != nil || entry.next != nil || entry.message.data != nil || entry.message.result != nil || !entry.deadline.IsZero() {
				t.Fatalf("entry %d retained state", i)
			}
		}
		if s.queue.first != nil || s.queue.last != nil || s.queue.bytes != 0 || s.queue.count != 0 {
			t.Fatal("queue did not return to empty")
		}
	})
}
