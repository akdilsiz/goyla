package test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/fasthttp/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// BenchmarkWebSocketWrite measures writes to a draining peer, without an
// echo or a handshake per message. Process-wide counts include the peer.
func BenchmarkWebSocketWrite(b *testing.B) {
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			b.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			_, reader, err := conn.NextReader()
			if err != nil {
				return
			}
			if _, err := io.Copy(io.Discard, reader); err != nil {
				b.Error(err)
				return
			}
		}
	}))
	b.Cleanup(srv.Close)
	client, err := goyla.NewClient(b.Context(), testLogger{}, false, srv.URL)
	if err != nil {
		b.Fatal(err)
	}
	ws, err := goyla.DialWebSocket(b.Context(), client, "/", goyla.WebSocketOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = ws.Close() })

	type event struct {
		Name string `json:"name" xml:"name" msgpack:"name"`
		Body string `json:"body" xml:"body" msgpack:"body"`
	}
	text := strings.Repeat("x", 1024)
	data := []byte(text)
	item := &event{Name: "Bilge", Body: text}
	rows := []event{*item, *item, *item, *item}
	for _, tc := range []struct {
		name string
		send func() error
	}{
		{"Text", func() error { return ws.WriteText(text) }},
		{"Binary", func() error { return ws.WriteBinary(data) }},
		{"JSON", func() error { return ws.WriteJSON(item) }},
		{"JSONL", func() error { return ws.WriteJSONL(rows) }},
		{"XML", func() error { return ws.WriteXML(item) }},
		{"Msgpack", func() error { return ws.WriteMsgpack(item) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := tc.send(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	b.Run("ParallelJSON", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := ws.WriteJSON(item); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}

// TestWebSocketWriteReuse verifies that a partial batch is never sent, that
// caller-owned input stays intact and that no previous payload reaches the peer.
func TestWebSocketWriteReuse(t *testing.T) {
	srv := socketServer(t, func(conn *websocket.Conn) {
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if !assert.NoError(t, conn.WriteMessage(kind, data)) {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, goyla.Options{
		MaxResponseBytes: 128 << 10, MaxJSONLLineBytes: 64,
	})
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()

	for _, size := range []int{70000, 1, 4096, 0, 11} {
		assert.Error(t, ws.WriteJSONL([]any{"partial", make(chan int)}))
		assert.Error(t, ws.WriteJSONL([]string{"first", strings.Repeat("x", 65)}))
		text := strings.Repeat("x", size)
		require.NoError(t, ws.WriteText(text))
		got, err := ws.ReadText()
		require.NoError(t, err)
		assert.Equal(t, text, got)

		input := bytes.Repeat([]byte{0xff}, size)
		original := bytes.Clone(input)
		require.NoError(t, ws.WriteBinary(input))
		assert.True(t, bytes.Equal(original, input))
		clear(input)
		data, err := ws.ReadBinary()
		require.NoError(t, err)
		assert.True(t, bytes.Equal(original, data))
	}
}

// TestWebSocketWriteIsolation stresses simultaneous writers across independent
// sessions. Each peer must see exactly its own complete messages, once each.
func TestWebSocketWriteIsolation(t *testing.T) {
	const sessions, writers = 3, 12
	srv := socketServer(t, func(conn *websocket.Conn) {
		for range writers {
			kind, data, err := conn.ReadMessage()
			if !assert.NoError(t, err) {
				return
			}
			if !assert.NoError(t, conn.WriteMessage(kind, data)) {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	var sockets [sessions]*goyla.WebSocket
	var want [sessions][]string
	results := make(chan error, sessions*writers) // One completion for each bounded sender.
	start := make(chan struct{})
	for i := range sockets {
		ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{})
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, ws.Close()) })
		sockets[i] = ws
		for j := range writers {
			text := fmt.Sprintf("%d:%d:%s", i, j, strings.Repeat("a", j*700))
			want[i] = append(want[i], text)
			go func() {
				select {
				case <-start:
					results <- ws.WriteJSON(text)
				case <-ctx.Done():
					results <- ctx.Err()
				}
			}()
		}
	}
	close(start)
	for i, ws := range sockets {
		got := make([]string, writers)
		for j := range got {
			require.NoError(t, ws.ReadJSON(&got[j]))
		}
		assert.ElementsMatch(t, want[i], got)
	}
	for range sessions * writers {
		select {
		case err := <-results:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("missing write completion")
		}
	}
}

// TestWebSocketWriteJSONLLimit counts the LF delimiters and verifies that an
// oversized batch is never partially sent or reused by the next write.
func TestWebSocketWriteJSONLLimit(t *testing.T) {
	srv := socketServer(t, func(conn *websocket.Conn) {
		kind, data, err := conn.ReadMessage()
		if !assert.NoError(t, err) {
			return
		}
		assert.Equal(t, websocket.TextMessage, kind)
		assert.Equal(t, "1\n2\n", string(data))
		assert.NoError(t, conn.WriteMessage(kind, data))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, goyla.Options{
		MaxResponseBytes: 4, MaxJSONLLineBytes: 1,
	})
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()

	assert.ErrorIs(t, ws.WriteText("12345"), websocket.ErrReadLimit)
	assert.ErrorIs(t, ws.WriteJSONL([]int{3, 4, 5}), websocket.ErrReadLimit)
	require.NoError(t, ws.WriteJSONL([]int{1, 2}))
	var rows []int
	require.NoError(t, ws.ReadJSONL(&rows))
	assert.Equal(t, []int{1, 2}, rows)
}
