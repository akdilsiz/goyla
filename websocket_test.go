package goyla

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fasthttp/websocket"
)

// TestReconnectBackoff uses virtual time to cover the full retry cap without
// network jitter, wall-clock sleeps or a real 25-second delay.
func TestReconnectBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := WebSocket{ctx: ctx}
		var delay time.Duration
		want := []int{100, 200, 400, 800, 1600, 3200, 6400, 12800, 25000, 25000}
		last := time.Now()
		calls := 0
		_, err := s.reconnect(func() (*websocket.Conn, error) {
			elapsed := time.Since(last)
			if calls >= len(want) || elapsed != time.Duration(want[calls])*time.Millisecond {
				t.Fatalf("attempt %d after %v; expected schedule in ms: %v", calls+1, elapsed, want)
			}
			calls++
			last = time.Now()
			if calls == len(want) {
				return nil, websocket.ErrBadHandshake
			}
			return nil, io.ErrUnexpectedEOF
		}, &delay)
		if !errors.Is(err, websocket.ErrBadHandshake) || calls != len(want) {
			t.Fatalf("got %d calls and %v, want %d calls and a rejected handshake", calls, err, len(want))
		}

		// Cancel partway through the longest wait, before another dial.
		time.AfterFunc(time.Second, cancel)
		_, err = s.reconnect(func() (*websocket.Conn, error) {
			t.Fatal("dial started after cancellation")
			return nil, net.ErrClosed
		}, &delay)
		if !errors.Is(err, context.Canceled) || time.Since(last) != time.Second {
			t.Fatalf("canceled backoff: got %v after %v", err, time.Since(last))
		}
	})
}

// TestSocketWriteReset checks the backing bytes directly, without assuming
// sync.Pool returns a particular object after a collection.
func TestSocketWriteReset(t *testing.T) {
	for _, size := range []int{1, maxPooledWriteBytes, maxPooledWriteBytes + 1} {
		var w socketWrite
		w.buf.Write(make([]byte, size))
		data := w.buf.Bytes()
		for i := range data {
			data[i] = 0x7f
		}
		capacity := w.buf.Cap()
		w.reset()
		if w.buf.Len() != 0 {
			t.Fatalf("reset(%d): got %d live bytes, want 0", size, w.buf.Len())
		}
		for _, v := range data {
			if v != 0 {
				t.Fatalf("reset(%d): retained message data", size)
			}
		}
		if capacity > maxPooledWriteBytes {
			capacity = 0
		}
		if w.buf.Cap() != capacity {
			t.Fatalf("reset(%d): got capacity %d, want %d", size, w.buf.Cap(), capacity)
		}
	}
}
