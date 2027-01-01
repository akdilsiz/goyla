package test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"math/big"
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

// TestWebSocketReconnectLostUpgrade drops an established connection and then
// two HTTP upgrades before the peer recovers. All attempts use the original
// request snapshot, including the CONNECT route and the query string.
func TestWebSocketReconnectLostUpgrade(t *testing.T) {
	const marker = "X-Local-Probe"
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	var hits atomic.Int32
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/base/events?room=7", r.URL.RequestURI())
		assert.Equal(t, "Bilge", r.Header.Get(marker))
		assert.Empty(t, r.Header.Get(proxyAuthHeader))
		n := hits.Add(1)
		if n == 2 || n == 3 {
			raw, _, err := http.NewResponseController(w).Hijack()
			if assert.NoError(t, err) {
				_ = raw.Close()
			}
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if !assert.NoError(t, err) {
			return
		}
		defer func() { _ = conn.Close() }()
		assert.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
		if n == 1 {
			_, data, err := conn.ReadMessage()
			assert.NoError(t, err)
			assert.Equal(t, "start", string(data))
			return
		}
		assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("recovered")))
		_, _, _ = conn.ReadMessage()
	}))
	t.Cleanup(srv.Close)
	proxy, tunnels := startConnectProxy(t)
	stats := &goyla.ConnStats{}
	base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL+"/base", goyla.Options{
		Stats: stats, Proxy: &goyla.ProxyOptions{URL: proxy},
	})
	require.NoError(t, err)
	base.AddRequestHeader(marker, "Bilge").AddRequestHeader(proxyAuthHeader, "local-only")
	ws, err := goyla.DialWebSocket(ctx, base, "/events?room=7", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	base.AddRequestHeader(marker, "Alp")
	require.NoError(t, ws.WriteText("start"))
	got, err := ws.ReadText()
	require.NoError(t, err)
	assert.Equal(t, "recovered", got)
	require.NoError(t, ws.Close())
	assert.Equal(t, int32(4), hits.Load())
	assert.Equal(t, hits.Load(), tunnels.Load())
	assert.Equal(t, int64(4), stats.ProxyOpened())
	assert.Equal(t, stats.ProxyOpened(), stats.ProxyClosed())
}

// blockedUpgrade holds the second HTTP handshake until explicitly released.
// No wall-clock delay is needed to put the session in its reconnect state.
func blockedUpgrade(ctx context.Context, t *testing.T) (string, <-chan struct{}, chan struct{}, *atomic.Int32) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var attempts atomic.Int32
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 2 {
			close(entered)
			select {
			case <-r.Context().Done():
				return
			case <-ctx.Done():
				return
			case <-release:
			}
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if !assert.NoError(t, err) {
			return
		}
		defer func() { _ = conn.Close() }()
		if n == 1 {
			return
		}
		assert.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
		assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("ready")))
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if !assert.NoError(t, conn.WriteMessage(kind, data)) {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, entered, release, &attempts
}

// TestWebSocketReconnectWriteTimeout checks that a timed-out handoff is
// never delivered on a later connection, even after the peer recovers.
func TestWebSocketReconnectWriteTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	endpoint, entered, release, attempts := blockedUpgrade(ctx, t)
	base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, endpoint, goyla.Options{WriteTimeout: 200 * time.Millisecond})
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("second upgrade missing")
	}
	assert.ErrorIs(t, ws.WriteText("expired"), os.ErrDeadlineExceeded)
	close(release)
	for _, want := range []string{"ready", "fresh", "end"} {
		if want != "ready" {
			require.NoError(t, ws.WriteText(want))
		}
		got, err := ws.ReadText()
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	assert.Equal(t, int32(2), attempts.Load())
}

// TestWebSocketReconnectCancellation checks both context owners and explicit
// close while a reconnect handshake, a read and a write are pending.
func TestWebSocketReconnectCancellation(t *testing.T) {
	for _, owner := range []string{"caller", "client", "close"} {
		t.Run(owner, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			endpoint, entered, _, attempts := blockedUpgrade(ctx, t)
			life, stop := context.WithCancel(ctx)
			defer stop()
			caller, abort := context.WithCancel(ctx)
			defer abort()
			client, err := goyla.NewClient(life, testLogger{}, false, endpoint)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(caller, client, "/", goyla.WebSocketOptions{AutoReconnect: true})
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("second upgrade missing")
			}
			read, write := make(chan error, 1), make(chan error, 1)
			go func() { _, err := ws.ReadText(); read <- err }()
			go func() { write <- ws.WriteText("cancel me") }()
			want := context.Canceled
			switch owner {
			case "caller":
				abort()
			case "client":
				stop()
			case "close":
				want = net.ErrClosed
				require.NoError(t, ws.Close())
			}
			for _, result := range []chan error{read, write} {
				select {
				case err := <-result:
					assert.ErrorIs(t, err, want)
				case <-ctx.Done():
					t.Fatal("pending operation not released")
				}
			}
			require.NoError(t, ws.Close())
			assert.NoError(t, ctx.Err())
			assert.Equal(t, int32(2), attempts.Load())
		})
	}
}

// TestWebSocketConcurrentRecovery checks exact message membership, not the
// arbitrary order in which concurrent writers reach the single writer.
func TestWebSocketConcurrentRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	endpoint, entered, release, attempts := blockedUpgrade(ctx, t)
	base, err := goyla.NewClient(ctx, testLogger{}, false, endpoint)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("second upgrade missing")
	}
	const writers = 12
	results := make(chan error, writers) // One completion per writer, even on test failure.
	want := make([]string, writers)
	for i := range writers {
		want[i] = fmt.Sprintf("item-%02d", i)
		go func(text string) { results <- ws.WriteText(text) }(want[i])
	}
	close(release)
	first, err := ws.ReadText()
	require.NoError(t, err)
	require.Equal(t, "ready", first)
	got := make([]string, writers)
	for i := range writers {
		got[i], err = ws.ReadText()
		require.NoError(t, err)
		require.NoError(t, <-results)
	}
	assert.ElementsMatch(t, want, got)
	assert.Equal(t, int32(2), attempts.Load())
}

// TestWebSocketClosePolicy checks observable reconnect decisions with peer
// close frames, not just a classification function. A second connection
// sends exactly one message and terminates normally.
func TestWebSocketClosePolicy(t *testing.T) {
	for _, tc := range []struct {
		name          string
		code          int
		auto, recover bool
	}{
		{"disabled", websocket.CloseServiceRestart, false, false},
		{"normal", websocket.CloseNormalClosure, true, false},
		{"protocol", websocket.CloseProtocolError, true, false},
		{"unsupported", websocket.CloseUnsupportedData, true, false},
		{"invalid payload", websocket.CloseInvalidFramePayloadData, true, false},
		{"policy", websocket.ClosePolicyViolation, true, false},
		{"too large", websocket.CloseMessageTooBig, true, false},
		{"application", 4001, true, false},
		{"going away", websocket.CloseGoingAway, true, true},
		{"restart", websocket.CloseServiceRestart, true, true},
		{"try later", websocket.CloseTryAgainLater, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var attempts atomic.Int32
			srv := socketServer(t, func(conn *websocket.Conn) {
				code := tc.code
				if attempts.Add(1) > 1 {
					assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("next")))
					code = websocket.CloseNormalClosure
				}
				assert.NoError(t, conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second)))
				_, _, _ = conn.ReadMessage()
			})
			base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: tc.auto})
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			wantCode, wantCount := tc.code, int32(1)
			if tc.recover {
				text, err := ws.ReadText()
				require.NoError(t, err)
				require.Equal(t, "next", text)
				wantCode, wantCount = websocket.CloseNormalClosure, 2
			}
			_, err = ws.ReadText()
			require.True(t, websocket.IsCloseError(err, wantCode), "got %v, want close %d", err, wantCode)
			assert.Equal(t, wantCount, attempts.Load())
		})
	}
}

// TestWebSocketReconnectOrder leaves the first message buffered across
// two reconnects. The session must not discard or reorder accepted data.
func TestWebSocketReconnectOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var attempts atomic.Int32
	second := make(chan struct{})
	srv := socketServer(t, func(conn *websocket.Conn) {
		n := attempts.Add(1)
		assert.NoError(t, conn.WriteMessage(websocket.BinaryMessage, []byte{byte(n)}))
		if n == 2 {
			close(second)
		}
		if n == 3 {
			assert.NoError(t, conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second)))
		}
	})
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	select {
	case <-second:
	case <-ctx.Done():
		t.Fatal("reconnect blocked by unread data")
	}
	for _, want := range []byte{1, 2, 3} {
		payload, err := ws.ReadBinary()
		require.NoError(t, err)
		assert.Equal(t, []byte{want}, payload)
	}
	_, err = ws.ReadBinary()
	assert.True(t, websocket.IsCloseError(err, websocket.CloseNormalClosure))
	assert.Equal(t, int32(3), attempts.Load())
}

// TestWebSocketMissedPongRecovery leaves the first peer silent. The next
// connection must process new traffic without reusing the expired deadline.
func TestWebSocketMissedPongRecovery(t *testing.T) {
	var attempts atomic.Int32
	srv := socketServer(t, func(conn *websocket.Conn) {
		if attempts.Add(1) == 1 {
			conn.SetPingHandler(func(string) error { return nil })
		} else {
			assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("alive")))
		}
		_, _, _ = conn.ReadMessage()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true, PingInterval: 30 * time.Millisecond, PongTimeout: 300 * time.Millisecond})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	got, err := ws.ReadText()
	require.NoError(t, err)
	assert.Equal(t, "alive", got)
	assert.Equal(t, int32(2), attempts.Load())
}

// TestWebSocketReconnectRejectsHTTP keeps redirects and authentication errors
// from sending a second upgrade or forwarding headers to a different origin.
func TestWebSocketReconnectRejectsHTTP(t *testing.T) {
	var forwarded atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { forwarded.Add(1); w.WriteHeader(http.StatusForbidden) }))
	t.Cleanup(other.Close)
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusUnauthorized, http.StatusProxyAuthRequired, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var attempts atomic.Int32
			upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if attempts.Add(1) == 1 {
					c, err := upgrader.Upgrade(w, r, nil)
					if assert.NoError(t, err) {
						_ = c.Close()
					}
					return
				}
				const locationHeader = "Location"
				w.Header().Set(locationHeader, other.URL)
				http.Error(w, "synthetic-private-body", status)
			}))
			t.Cleanup(srv.Close)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			client, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			ws, err := goyla.DialWebSocket(ctx, client, "/private-marker", goyla.WebSocketOptions{AutoReconnect: true})
			require.NoError(t, err)
			defer func() { assert.NoError(t, ws.Close()) }()
			_, err = ws.ReadText()
			require.Error(t, err)
			assert.NotErrorIs(t, err, context.DeadlineExceeded)
			assert.NotContains(t, err.Error(), "synthetic-private-body")
			assert.NotContains(t, err.Error(), "private-marker")
			assert.Equal(t, int32(2), attempts.Load())
			assert.Zero(t, forwarded.Load())
		})
	}
}

// TestWebSocketReconnectPinRotation presents a different but equally trusted
// leaf on reconnect. A strict client must still check the original pin before
// sending the second HTTP upgrade, even through a CONNECT tunnel.
func TestWebSocketReconnectPinRotation(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Unix(1, 0), NotAfter: time.Unix(4102444800, 0),
		KeyUsage: x509.KeyUsageCertSign,
	}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	require.NoError(t, err)
	ca, err = x509.ParseCertificate(root)
	require.NoError(t, err)
	var leaves [2]tls.Certificate
	for i := range leaves {
		leafPublic, leafPrivate, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, leafPublic, key)
		require.NoError(t, err)
		leaves[i] = tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leafPrivate}
	}
	var hellos, upgrades atomic.Int32
	upgrader := websocket.Upgrader{HandshakeTimeout: time.Second}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrades.Add(1)
		conn, err := upgrader.Upgrade(w, r, nil)
		if assert.NoError(t, err) {
			_ = conn.Close()
		}
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: leaves[:1],
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			if hellos.Add(1) == 1 {
				return nil, nil
			}
			return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: leaves[1:]}, nil
		},
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	proxy, tunnels := startConnectProxy(t)
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	base, err = base.WithProxy(proxy).WithCertificate(root, false)
	require.NoError(t, err)
	// Goyla's pin contract uses SHA-256 of the full DER certificate.
	pin := sha256.Sum256(leaves[0].Certificate[0])
	ws, err := goyla.DialWebSocket(ctx, base.Copy().WithFingerprint(hex.EncodeToString(pin[:])), "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	defer func() { assert.NoError(t, ws.Close()) }()
	_, err = ws.ReadText()
	require.Error(t, err)
	require.NoError(t, ctx.Err())
	require.Equal(t, int32(2), hellos.Load())
	assert.Equal(t, int32(2), tunnels.Load())
	assert.Equal(t, int32(1), upgrades.Load())

	// The rotated leaf is valid for the same hostname and CA without the pin.
	control, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{})
	require.NoError(t, err)
	require.NoError(t, control.Close())
	assert.Equal(t, int32(2), upgrades.Load())
}

// TestWebSocketCloseWithUnreadData checks that a slow consumer cannot hold
// shutdown hostage and that concurrent close calls all join the same session.
func TestWebSocketCloseWithUnreadData(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	written := make(chan struct{})
	srv := socketServer(t, func(conn *websocket.Conn) {
		for range 3 {
			if !assert.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("pending"))) {
				return
			}
		}
		close(written)
		_, _, _ = conn.ReadMessage()
	})
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ws, err := goyla.DialWebSocket(ctx, base, "/", goyla.WebSocketOptions{AutoReconnect: true})
	require.NoError(t, err)
	select {
	case <-written:
	case <-ctx.Done():
		t.Fatal("peer never finished sending")
	}
	const closers = 6
	results := make(chan error, closers) // Each caller can finish even on assertion failure.
	for range closers {
		go func() { results <- ws.Close() }()
	}
	for range closers {
		select {
		case err := <-results:
			assert.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("Close blocked on unread data")
		}
	}
	assert.ErrorIs(t, ws.WriteBinary(nil), net.ErrClosed)
}
