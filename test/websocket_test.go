package test

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/fasthttp/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// socketServer runs a bounded loopback endpoint and owns its test connections.
func socketServer(t *testing.T, serve func(*websocket.Conn)) *httptest.Server {
	t.Helper()
	upgrader := websocket.Upgrader{HandshakeTimeout: 3 * time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if !assert.NoError(t, err) {
			return
		}
		defer func() { _ = conn.Close() }()
		assert.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		assert.NoError(t, conn.SetWriteDeadline(time.Now().Add(5*time.Second)))
		serve(conn)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestWebSocketFormats compares both the opcode and bytes against a peer
// that does not use Goyla's encoders or decoders.
func TestWebSocketFormats(t *testing.T) {
	type person struct {
		Name string `json:"name" xml:"name" msgpack:"name"`
	}
	want := person{Name: "Bilge"}
	frames := []struct {
		opcode int
		data   string
	}{
		{websocket.TextMessage, "İstanbul"},
		{websocket.BinaryMessage, "\x00\xff"},
		{websocket.TextMessage, `{"name":"Bilge"}`},
		{websocket.TextMessage, "{\"name\":\"Bilge\"}\n{\"name\":\"Alp\"}\n"},
		{websocket.TextMessage, "<person><name>Bilge</name></person>"},
		{websocket.BinaryMessage, "\x81\xa4name\xa5Bilge"},
	}
	srv := socketServer(t, func(conn *websocket.Conn) {
		for _, frame := range frames {
			kind, payload, err := conn.ReadMessage()
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, frame.opcode, kind)
			assert.Equal(t, []byte(frame.data), payload)
			if !assert.NoError(t, conn.WriteMessage(frame.opcode, []byte(frame.data))) {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/events", goyla.WebSocketOptions{})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()

	require.NoError(t, ws.WriteText("İstanbul"))
	text, err := ws.ReadText()
	require.NoError(t, err)
	assert.Equal(t, "İstanbul", text)
	require.NoError(t, ws.WriteBinary([]byte{0, 255}))
	data, err := ws.ReadBinary()
	require.NoError(t, err)
	assert.Equal(t, []byte{0, 255}, data)

	var fromJSON, fromXML, fromPack person
	require.NoError(t, ws.WriteJSON(want))
	require.NoError(t, ws.ReadJSON(&fromJSON))
	assert.Equal(t, want, fromJSON)
	rows := []person{want, {Name: "Alp"}}
	var fromLines []person
	require.NoError(t, ws.WriteJSONL(rows))
	require.NoError(t, ws.ReadJSONL(&fromLines))
	assert.Equal(t, rows, fromLines)
	require.NoError(t, ws.WriteXML(want))
	require.NoError(t, ws.ReadXML(&fromXML))
	assert.Equal(t, want, fromXML)
	require.NoError(t, ws.WriteMsgpack(want))
	require.NoError(t, ws.ReadMsgpack(&fromPack))
	assert.Equal(t, want, fromPack)
}

// TestWebSocketReconnect checks transient loss, terminal close and no replay.
func TestWebSocketReconnect(t *testing.T) {
	var attempts atomic.Int32
	srv := socketServer(t, func(conn *websocket.Conn) {
		n := attempts.Add(1)
		if n == 1 {
			_, data, err := conn.ReadMessage()
			assert.NoError(t, err)
			assert.Equal(t, "first", string(data))
			return
		}
		assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("ready")))
		_, data, err := conn.ReadMessage()
		assert.NoError(t, err)
		assert.Equal(t, "second", string(data))
		assert.NoError(t, conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second)))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	require.NoError(t, ws.WriteText("first"))
	text, err := ws.ReadText()
	require.NoError(t, err)
	require.Equal(t, "ready", text)
	require.NoError(t, ws.WriteText("second"))
	_, err = ws.ReadText()
	require.Error(t, err)
	assert.False(t, errors.Is(err, context.DeadlineExceeded))
	assert.Equal(t, int32(2), attempts.Load())
}

// TestWebSocketTLSProxy verifies both the handshake and the tunneled data path.
func TestWebSocketTLSProxy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var hits atomic.Int32
	u := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "/base/events?q=1", r.URL.RequestURI())
		assert.Empty(t, r.Header.Get(proxyAuthHeader))
		assert.Equal(t, "Alp", r.Header.Get("X-Local-Probe"))
		assert.NotEqual(t, "wrong.invalid", r.Host)
		conn, err := u.Upgrade(w, r, nil)
		if !assert.NoError(t, err) {
			return
		}
		defer func() { _ = conn.Close() }()
		assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("ready")))
	}))
	t.Cleanup(srv.Close)
	proxy, tunnels := startConnectProxy(t)
	stats := &goyla.ConnStats{}
	client, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL+"/base", goyla.Options{
		Stats: stats, Proxy: &goyla.ProxyOptions{URL: proxy},
	})
	require.NoError(t, err)
	client.AddRequestHeader(proxyAuthHeader, "synthetic").AddRequestHeader("X-Local-Probe", "Alp").AddRequestHeader("Host", "wrong.invalid")
	_, err = goyla.DialWebSocket(ctx, client, "/events?q=1", goyla.WebSocketOptions{})
	require.Error(t, err)
	der := srv.Certificate().Raw
	client, err = client.WithCertificate(der, false)
	require.NoError(t, err)
	_, err = goyla.DialWebSocket(ctx, client.Copy().WithFingerprint("bad"), "/events?q=1", goyla.WebSocketOptions{})
	require.Error(t, err)
	assert.Zero(t, hits.Load())
	pin := sha256.Sum256(der)
	ws, err := goyla.DialWebSocket(ctx, client.WithFingerprint(hex.EncodeToString(pin[:])), "/events?q=1", goyla.WebSocketOptions{})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	got, err := ws.ReadText()
	require.NoError(t, err)
	assert.Equal(t, "ready", got)
	require.NoError(t, ws.Close())
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, int32(3), tunnels.Load())
	assert.Equal(t, int64(3), stats.ProxyOpened())
	assert.Equal(t, stats.ProxyOpened(), stats.ProxyClosed())
}

// TestWebSocketProxyTrustRestore verifies that a failed trust update resumes
// hostname checks inside the tunnel before any WebSocket upgrade is sent.
func TestWebSocketProxyTrustRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var hits atomic.Int32
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(target.Close)
	// The test certificate covers the loopback IP, not the DNS name.
	require.Error(t, target.Certificate().VerifyHostname("localhost"))
	endpoint := strings.Replace(target.URL, "127.0.0.1", "localhost", 1)
	proxy, tunnels := startConnectProxy(t)
	client, err := goyla.NewClient(ctx, testLogger{}, false, endpoint)
	require.NoError(t, err)
	client, err = client.WithProxy(proxy).WithCertificate(target.Certificate().Raw, true)
	require.NoError(t, err)
	_, err = goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{})
	require.ErrorContains(t, err, "403")
	require.Equal(t, int32(1), hits.Load())

	updated, err := client.WithCertificate([]byte("invalid DER"), false)
	require.Error(t, err)
	require.Nil(t, updated)
	_, err = goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{})
	var mismatch x509.HostnameError
	require.ErrorAs(t, err, &mismatch)
	assert.Equal(t, int32(2), tunnels.Load())
	assert.Equal(t, int32(1), hits.Load())
}

// TestWebSocketValidation checks invalid input and that a rejected proxy
// never falls back to the reachable origin.
func TestWebSocketValidation(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	other, err := goyla.NewClient(ctx, testLogger{}, false, u.Scheme+"://"+u.Hostname())
	require.NoError(t, err)
	stopped, stop := context.WithCancel(ctx)
	stop()
	inactive, err := goyla.NewClient(stopped, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	for _, tc := range []struct {
		c    goyla.Client
		path string
		opts goyla.WebSocketOptions
	}{
		{nil, "/", goyla.WebSocketOptions{}},
		{other, ":" + u.Port() + "/", goyla.WebSocketOptions{}},
		{base, "/#fragment", goyla.WebSocketOptions{}},
		{base, "/", goyla.WebSocketOptions{HandshakeTimeout: -1}},
		{base, "/", goyla.WebSocketOptions{PongTimeout: time.Second}},
		{inactive, "/", goyla.WebSocketOptions{}},
		{base.Copy().WithProxy(nil), "/", goyla.WebSocketOptions{}},
	} {
		ws, err := goyla.DialWebSocket(ctx, tc.c, tc.path, tc.opts)
		assert.Error(t, err)
		assert.Nil(t, ws)
	}
	_, err = goyla.DialWebSocket(stopped, base, "/", goyla.WebSocketOptions{})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, hits.Load())
	_, err = goyla.DialWebSocket(ctx, base, "/private-marker", goyla.WebSocketOptions{AutoReconnect: true})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "private-marker")
	assert.Equal(t, int32(1), hits.Load())
}

// TestWebSocketCancellation interrupts the HTTP upgrade and a live read
// without waiting for the peer to respond.
func TestWebSocketCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	attempt, abort := context.WithCancel(ctx)
	defer abort()
	blocked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		abort()
		select {
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	}))
	t.Cleanup(blocked.Close)
	client, err := goyla.NewClient(ctx, testLogger{}, false, blocked.URL)
	require.NoError(t, err)
	_, err = goyla.DialWebSocket(attempt, client, "/", goyla.WebSocketOptions{})
	require.ErrorIs(t, err, context.Canceled)

	srv := socketServer(t, func(conn *websocket.Conn) { _, _, _ = conn.ReadMessage() })
	life, stop := context.WithCancel(ctx)
	defer stop()
	client, err = goyla.NewClient(life, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	stop()
	_, err = ws.ReadText()
	assert.ErrorIs(t, err, context.Canceled)
	require.NoError(t, ws.Close())
	assert.ErrorIs(t, ws.WriteText("closed"), context.Canceled)
}

// TestWebSocketBoundaries keeps decode errors local to one message.
func TestWebSocketBoundaries(t *testing.T) {
	srv := socketServer(t, func(conn *websocket.Conn) {
		for _, msg := range []struct {
			kind int
			body string
		}{
			{websocket.BinaryMessage, "bad type"},
			{websocket.TextMessage, "1\nwrong\n"},
			{websocket.TextMessage, "1\r\n2"},
			{websocket.TextMessage, "123456"},
			{websocket.BinaryMessage, "\x01\x02"},
			{websocket.BinaryMessage, "\xc1"},
			{websocket.TextMessage, "<a/><b/>"},
			{websocket.TextMessage, "false"},
			{websocket.TextMessage, strings.Repeat("x", 33)},
		} {
			if !assert.NoError(t, conn.WriteMessage(msg.kind, []byte(msg.body))) {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, goyla.Options{MaxResponseBytes: 32, MaxJSONLLineBytes: 5})
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	assert.Error(t, ws.WriteText("\xff"))
	assert.Error(t, ws.WriteBinary(make([]byte, 33)))
	assert.Error(t, ws.WriteJSONL([]int{123456}))
	assert.Error(t, ws.WriteJSON(make(chan int)))
	assert.Error(t, ws.WriteXML(make(chan int)))
	assert.Error(t, ws.WriteMsgpack(make(chan int)))
	_, err = ws.ReadText()
	assert.Error(t, err)
	rows := []int{9}
	assert.Error(t, ws.ReadJSONL(rows))
	assert.Error(t, ws.ReadJSONL(&rows))
	assert.Equal(t, []int{9}, rows)
	require.NoError(t, ws.ReadJSONL(&rows))
	assert.Equal(t, []int{1, 2}, rows)
	assert.Error(t, ws.ReadJSONL(&rows))
	var value int
	assert.Error(t, ws.ReadMsgpack(&value))
	assert.Error(t, ws.ReadMsgpack(&value))
	assert.Error(t, ws.ReadXML(&struct{}{}))
	var ok bool
	require.NoError(t, ws.ReadJSON(&ok))
	_, err = ws.ReadText()
	require.ErrorIs(t, err, websocket.ErrReadLimit)
	assert.ErrorIs(t, ws.ReadJSON(&ok), websocket.ErrReadLimit)
	assert.ErrorIs(t, ws.ReadMsgpack(&value), websocket.ErrReadLimit)
	assert.ErrorIs(t, ws.ReadXML(&value), websocket.ErrReadLimit)
	assert.ErrorIs(t, ws.ReadJSONL(&rows), websocket.ErrReadLimit)
}

// TestWebSocketHeartbeat confirms automatic ping and pong handling with an idle application.
func TestWebSocketHeartbeat(t *testing.T) {
	ping := make(chan struct{}, 1)
	srv := socketServer(t, func(conn *websocket.Conn) {
		pong := conn.PingHandler()
		conn.SetPingHandler(func(data string) error {
			if err := pong(data); err != nil {
				return err
			}
			select {
			case ping <- struct{}{}:
			default:
			}
			return nil
		})
		_, _, _ = conn.ReadMessage()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{PingInterval: 10 * time.Millisecond})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-ping:
	case <-ctx.Done():
		t.Fatal("no automatic ping")
	}
	require.NoError(t, ws.Close())
	assert.ErrorIs(t, ws.WriteText("after close"), net.ErrClosed)
}

// TestWebSocketProtocolErrors ensures invalid text and policy closes are terminal.
func TestWebSocketProtocolErrors(t *testing.T) {
	for _, policy := range []bool{false, true} {
		var hits atomic.Int32
		srv := socketServer(t, func(conn *websocket.Conn) {
			hits.Add(1)
			if policy {
				assert.NoError(t, conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, ""), time.Now().Add(time.Second)))
				return
			}
			assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte{0xff}))
		})
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		client, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
		require.NoError(t, err)
		ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{AutoReconnect: true})
		require.NoError(t, err)
		_, err = ws.ReadText()
		cancel()
		require.NoError(t, ws.Close())
		require.Error(t, err)
		assert.NotErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, int32(1), hits.Load())
	}
}

// TestWebSocketFailedReconnect verifies that a failed HTTP upgrade after a
// transient drop ends the session, even when automatic reconnect is enabled.
func TestWebSocketFailedReconnect(t *testing.T) {
	var hits atomic.Int32
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) > 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if assert.NoError(t, err) {
			_ = conn.Close()
		}
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	client, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	_, err = ws.ReadText()
	require.Error(t, err)
	assert.NotErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, int32(2), hits.Load())
}

// TestWebSocketNoPong uses a silent peer to check the read deadline.
func TestWebSocketNoPong(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	srv := socketServer(t, func(conn *websocket.Conn) {
		conn.SetPingHandler(func(string) error { return nil })
		_, _, _ = conn.ReadMessage()
	})
	client, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, client, "/", goyla.WebSocketOptions{PingInterval: 20 * time.Millisecond, PongTimeout: 250 * time.Millisecond})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	_, err = ws.ReadText()
	var timeout net.Error
	require.ErrorAs(t, err, &timeout)
	assert.True(t, timeout.Timeout())
	assert.NoError(t, ctx.Err())
}

// TestWebSocketClose checks that a local shutdown is not reported to the
// peer as an abnormal loss, and stops a pending read without a reconnect.
func TestWebSocketClose(t *testing.T) {
	observed := make(chan error, 1)
	srv := socketServer(t, func(conn *websocket.Conn) {
		_, _, err := conn.ReadMessage()
		observed <- err
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	require.NoError(t, ws.Close())
	require.NoError(t, ws.Close())
	_, err = ws.ReadText()
	assert.ErrorIs(t, err, net.ErrClosed)
	select {
	case err := <-observed:
		assert.True(t, websocket.IsCloseError(err, websocket.CloseNormalClosure), "peer close: %v", err)
	case <-ctx.Done():
		t.Fatal("peer did not observe shutdown")
	}
}

// BenchmarkWebSocket measures a single persistent connection, not the handshake.
func BenchmarkWebSocket(b *testing.B) {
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
				b.Error(err)
				return
			}
		}
	}))
	b.Cleanup(srv.Close)
	base, err := goyla.NewClient(b.Context(), testLogger{}, false, srv.URL)
	if err != nil {
		b.Fatal(err)
	}
	ws, err := goyla.DialWebSocket(b.Context(), base, "/", goyla.WebSocketOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = ws.Close() })
	const message = "Merhaba Bilge"
	b.SetBytes(int64(len(message)))
	b.ReportAllocs()
	for b.Loop() {
		if err := ws.WriteText(message); err != nil {
			b.Fatal(err)
		}
		got, err := ws.ReadText()
		if err != nil || got != message {
			b.Fatalf("ReadText: got %q, want %q, error %v", got, message, err)
		}
	}
}
