package test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/fasthttp/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWebSocketQueueLimits rejects impossible settings without opening a socket.
func TestWebSocketQueueLimits(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	base, err := goyla.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	for _, opts := range []goyla.WebSocketOptions{
		{IncomingQueueSize: -1}, {OutgoingQueueSize: -1}, {MaxQueuedBytes: -1},
		{IncomingQueueSize: 65537}, {OutgoingQueueSize: 65537},
	} {
		ws, err := goyla.DialWebSocket(t.Context(), base, "/", opts)
		require.Error(t, err)
		assert.Nil(t, ws)
	}
	assert.Zero(t, hits.Load())
}

// TestWebSocketBufferedExpiry holds the upgrade past the enqueue deadline.
// Neither admitted nor blocked writes may escape when a new peer takes over.
func TestWebSocketBufferedExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	endpoint, entered, resume, attempts := blockedUpgrade(ctx, t)
	client, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, endpoint, goyla.Options{WriteTimeout: 300 * time.Millisecond})
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{
		AutoReconnect: true, IncomingQueueSize: 4, OutgoingQueueSize: 2, MaxQueuedBytes: 16,
	})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("missing second upgrade")
	}
	const writers = 8
	results := make(chan error, writers) // One result per caller, including blocked senders.
	for i := range writers {
		go func() { results <- ws.WriteText(fmt.Sprintf("stale-%d", i)) }()
	}
	for range writers {
		select {
		case err := <-results:
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		case <-ctx.Done():
			t.Fatal("a write outlived its queue timeout")
		}
	}
	close(resume)
	ready, err := ws.ReadText()
	require.NoError(t, err)
	require.Equal(t, "ready", ready)
	input := bytes.Repeat([]byte{9}, 16)
	require.ErrorIs(t, ws.WriteBinary(make([]byte, 17)), websocket.ErrReadLimit)
	require.NoError(t, ws.WriteBinary(input))
	clear(input)
	got, err := ws.ReadBinary()
	require.NoError(t, err)
	assert.Equal(t, bytes.Repeat([]byte{9}, 16), got)
	assert.Equal(t, int32(2), attempts.Load())
}

// TestWebSocketBufferedShutdown covers both queued and blocked callers during
// a stalled reconnect, including the case where the session ends by Close.
func TestWebSocketBufferedShutdown(t *testing.T) {
	for _, mode := range []string{"close", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			endpoint, entered, _, attempts := blockedUpgrade(ctx, t)
			base, err := goyla.NewClient(ctx, testLogger{}, false, endpoint)
			require.NoError(t, err)
			caller, stop := context.WithCancel(ctx)
			defer stop()
			ws, err := goyla.DialWebSocket(caller, base, "/", goyla.WebSocketOptions{AutoReconnect: true, OutgoingQueueSize: 4, MaxQueuedBytes: 32})
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("missing reconnect")
			}
			const senders = 16
			results := make(chan error, senders) // Each concurrent writer reports once.
			started := make(chan struct{})
			for range senders {
				go func() { started <- struct{}{}; results <- ws.WriteText("waiting") }()
			}
			for range senders {
				<-started
			}
			want := context.Canceled
			if mode == "close" {
				want = net.ErrClosed
				require.NoError(t, ws.Close())
			} else {
				stop()
			}
			for range senders {
				select {
				case err := <-results:
					assert.ErrorIs(t, err, want)
				case <-ctx.Done():
					t.Fatal("shutdown left a waiting sender")
				}
			}
			require.NoError(t, ws.Close())
			assert.Equal(t, int32(2), attempts.Load())
			assert.ErrorIs(t, ws.WriteBinary(nil), want)
		})
	}
}

// BenchmarkWebSocketQueue uses concurrent writers and one reader on a real
// loopback echo connection. Each run verifies all 1 KiB replies before return.
func BenchmarkWebSocketQueue(b *testing.B) {
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			b.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if err := conn.WriteMessage(kind, data); err != nil {
				return
			}
		}
	}))
	b.Cleanup(srv.Close)
	base, err := goyla.NewClient(b.Context(), testLogger{}, false, srv.URL)
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte{42}, 1024)
	for _, size := range []int{0, 1, 4, 8, 16, 32, 64} {
		name := fmt.Sprintf("Size%d", size)
		if size == 0 {
			name = "Default"
		}
		b.Run(name, func(b *testing.B) {
			ctx, cancel := context.WithTimeout(b.Context(), 15*time.Second)
			defer cancel()
			opts := goyla.WebSocketOptions{IncomingQueueSize: size, OutgoingQueueSize: size}
			ws, err := goyla.DialWebSocket(ctx, base, "/", opts)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = ws.Close() }()
			done := make(chan error, 1)
			go func() {
				for range b.N {
					data, err := ws.ReadBinary()
					if err != nil {
						done <- err
						return
					}
					if !bytes.Equal(data, payload) {
						done <- fmt.Errorf("unexpected echo length %d", len(data))
						return
					}
				}
				done <- nil
			}()
			b.SetParallelism(4)
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := ws.WriteBinary(payload); err != nil {
						b.Error(err)
						cancel()
						return
					}
				}
			})
			if err := <-done; err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
		})
	}
}

// TestWebSocketSharedQueueBudget uses a pong as a delivery barrier. The
// first unread message must count against writes until it is consumed.
func TestWebSocketSharedQueueBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	pong := make(chan struct{}, 1)
	srv := socketServer(t, func(conn *websocket.Conn) {
		conn.SetPongHandler(func(string) error {
			select {
			case pong <- struct{}{}:
			default:
			}
			return nil
		})
		if !assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("Bilge"))) {
			return
		}
		if !assert.NoError(t, conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second))) {
			return
		}
		kind, data, err := conn.ReadMessage()
		if !assert.NoError(t, err) {
			return
		}
		assert.Equal(t, "12345678", string(data))
		assert.NoError(t, conn.WriteMessage(kind, data))
	})
	base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, goyla.Options{WriteTimeout: 300 * time.Millisecond})
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{IncomingQueueSize: 4, OutgoingQueueSize: 4, MaxQueuedBytes: 8})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-pong:
	case <-ctx.Done():
		t.Fatal("missing delivery barrier")
	}
	assert.ErrorIs(t, ws.WriteText("1234"), os.ErrDeadlineExceeded)
	_, err = ws.ReadBinary()
	require.Error(t, err, "a type mismatch must still return the byte credit")
	require.NoError(t, ws.WriteText("12345678"))
	text, err := ws.ReadText()
	require.NoError(t, err)
	assert.Equal(t, "12345678", text)
}

// TestWebSocketInboxBurst checks that four messages can be buffered before
// the application reads and that an exact byte limit does not stall control frames.
func TestWebSocketInboxBurst(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pong := make(chan struct{}, 1)
	values := []string{"a", "bb", "", "ccc"}
	srv := socketServer(t, func(conn *websocket.Conn) {
		conn.SetPongHandler(func(string) error {
			select {
			case pong <- struct{}{}:
			default:
			}
			return nil
		})
		for _, value := range values {
			if !assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(value))) {
				return
			}
		}
		assert.NoError(t, conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)))
		_, _, _ = conn.ReadMessage()
	})
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{IncomingQueueSize: 4, MaxQueuedBytes: 6})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-pong:
	case <-ctx.Done():
		t.Fatal("reader stalled before the configured capacity")
	}
	for _, value := range values {
		got, err := ws.ReadText()
		require.NoError(t, err)
		assert.Equal(t, value, got)
	}
}

// TestWebSocketQueueStall checks slot and byte backpressure separately.
// Neither may silently discard the message already delivered to the queue.
func TestWebSocketQueueStall(t *testing.T) {
	for _, tc := range []struct {
		name         string
		slots, limit int
	}{
		{"count", 1, 16}, {"bytes", 4, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			closed := make(chan struct{})
			srv := socketServer(t, func(conn *websocket.Conn) {
				defer close(closed)
				for _, text := range []string{"Bilge", "Alp"} {
					if !assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(text))) {
						return
					}
				}
				_, _, _ = conn.ReadMessage()
			})
			base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{IncomingQueueSize: tc.slots, MaxQueuedBytes: tc.limit, PingInterval: 50 * time.Millisecond, PongTimeout: 400 * time.Millisecond})
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("full queue never released connection")
			}
			got, err := ws.ReadText()
			require.NoError(t, err)
			assert.Equal(t, "Bilge", got)
			_, err = ws.ReadText()
			require.Error(t, err)
			assert.NoError(t, ctx.Err())
		})
	}
}

// TestWebSocketBufferedRecovery verifies that every pending writer sees the
// actual result and a new connection receives each complete message once.
func TestWebSocketBufferedRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	endpoint, entered, resume, attempts := blockedUpgrade(ctx, t)
	base, err := goyla.NewClient(ctx, testLogger{}, false, endpoint)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true, IncomingQueueSize: 8, OutgoingQueueSize: 4, MaxQueuedBytes: 128})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("missing reconnect")
	}
	const senders = 16
	results := make(chan error, senders) // One completion per concurrent write.
	started := make(chan struct{})
	want := make([]string, senders)
	for i := range senders {
		want[i] = fmt.Sprintf("Bilge-%02d", i)
		go func(text string) { started <- struct{}{}; results <- ws.WriteJSON(text) }(want[i])
	}
	for range senders {
		<-started
	}
	select {
	case err := <-results:
		t.Fatalf("write returned before upgrade: %v", err)
	default:
	}
	close(resume)
	ready, err := ws.ReadText()
	require.NoError(t, err)
	require.Equal(t, "ready", ready)
	got := make([]string, senders)
	for i := range got {
		require.NoError(t, ws.ReadJSON(&got[i]))
		require.NoError(t, <-results)
	}
	assert.ElementsMatch(t, want, got)
	assert.Equal(t, int32(2), attempts.Load())
}

// TestWebSocketBufferedRefusal checks that a final handshake error reaches
// all pending and subsequent writers. No third connection is allowed.
func TestWebSocketBufferedRefusal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var hits atomic.Int32
	entered, refuse := make(chan struct{}), make(chan struct{})
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			conn, err := upgrader.Upgrade(w, r, nil)
			if assert.NoError(t, err) {
				_ = conn.Close()
			}
			return
		}
		if n == 2 {
			close(entered)
			select {
			case <-refuse:
			case <-ctx.Done():
				return
			}
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true, OutgoingQueueSize: 8})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("missing reconnect")
	}
	const writers = 16
	results := make(chan error, writers) // One result for each pending caller.
	started := make(chan struct{})
	for range writers {
		go func() {
			started <- struct{}{}
			results <- ws.WriteText("pending")
		}()
	}
	for range writers {
		<-started
	}
	close(refuse)
	_, terminal := ws.ReadText()
	require.ErrorContains(t, terminal, "HTTP 403")
	for range writers {
		select {
		case err := <-results:
			assert.ErrorIs(t, err, terminal)
		case <-ctx.Done():
			t.Fatal("missing terminal write result")
		}
	}
	assert.ErrorIs(t, ws.WriteText("late"), terminal)
	assert.Equal(t, int32(2), hits.Load())
}
