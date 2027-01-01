package goyla

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fasthttp/websocket"
)

// TestSocketQueueTransportFailure injects faults only after a real upgrade.
// A failed write must reach its caller, not just the session supervisor.
func TestSocketQueueTransportFailure(t *testing.T) {
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = peer.Close() }() // The client aborts the connection.
		if err := peer.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Error(err)
			return
		}
		if _, _, err := peer.ReadMessage(); err == nil {
			t.Error("failed write reached the peer")
		}
	}))
	t.Cleanup(server.Close)
	for _, mode := range []string{"closed", "ping", "queued"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			raw := &writeFaultConn{}
			dialer := websocket.Dialer{NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				raw.Conn = conn
				return raw, nil
			}}
			conn, resp, err := dialer.DialContext(ctx, "ws://"+server.Listener.Addr().String(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := resp.Body.Close(); err != nil {
				_ = conn.Close()
				t.Fatal(err)
			}
			s := WebSocket{ctx: ctx, writeTimeout: time.Second, limit: 8, options: WebSocketOptions{
				PingInterval: time.Minute, PongTimeout: time.Minute, OutgoingQueueSize: 1, MaxQueuedBytes: 8,
			}}
			s.queue.ready = make(chan struct{}, 1)
			fault := errors.New("synthetic socket write failure")
			raw.fault = fault
			switch mode {
			case "closed":
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}
				if err := s.serve(conn); !errors.Is(err, net.ErrClosed) {
					t.Fatalf("closed connection: %v", err)
				}
			case "ping":
				s.options.PingInterval = time.Millisecond
				if err := s.serve(conn); !errors.Is(err, fault) {
					t.Fatalf("ping error: %v", err)
				}
			case "queued":
				result := make(chan error, 1)
				go func() { result <- s.WriteText("Alp") }()
				serveErr := s.serve(conn)
				writeErr := <-result
				if !errors.Is(serveErr, fault) || !errors.Is(writeErr, fault) {
					t.Fatalf("serve = %v, write = %v, want the socket failure", serveErr, writeErr)
				}
				if s.queue.count != 0 || s.queue.bytes != 0 {
					t.Fatal("failed write retained a slot or payload credit")
				}
			}
		})
	}
}

// TestSocketQueueAdmission verifies that time spent waiting for space counts
// against the same deadline even if the timeout signal has not arrived yet.
func TestSocketQueueAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := WebSocket{ctx: ctx, options: WebSocketOptions{OutgoingQueueSize: 1, MaxQueuedBytes: 1}}
		s.queue.ready = make(chan struct{}, 1)
		s.incoming = make(chan socketMessage, 1)
		if err := s.deliver(socketMessage{kind: websocket.BinaryMessage, data: []byte{1}}, nil); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		msg := socketMessage{data: []byte{2}, result: make(chan error, 1)}
		deadline := time.Now().Add(time.Second)
		go func() { done <- s.enqueueWrite(&queuedWrite{}, msg, deadline, nil) }()
		synctest.Wait()
		if s.queue.space == nil || s.queue.count != 0 {
			t.Fatal("writer did not wait for the incoming byte credit")
		}
		<-time.After(time.Second)
		if data, err := s.ReadBinary(); err != nil || len(data) != 1 || data[0] != 1 {
			t.Fatal("buffered input lost while a writer was waiting")
		}
		if err := <-done; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("late admission: got %v, want deadline exceeded", err)
		}
		if s.queue.count != 0 || s.queue.bytes != 0 || len(s.queue.ready) != 0 {
			t.Fatal("expired write left queue state or a writer notification")
		}
	})
}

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
