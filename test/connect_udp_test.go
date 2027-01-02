package test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"
	"github.com/quic-go/quic-go/quicvarint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// connectUDPPeer serves a synthetic HTTP/3 proxy. Only the test can choose
// the fixed loopback destination; request data never selects a socket.
func connectUDPPeer(t *testing.T, datagrams bool, handler http.HandlerFunc, versions ...quic.Version) goyla.ConnectUDPOptions {
	t.Helper()
	// Leave room for the origin's handshake in the datagram-only cases.
	return connectUDPServer(t, "127.0.0.1:0", datagrams, handler, &quic.Config{InitialPacketSize: 1400, Versions: versions})
}

// connectUDPServer lets the MTU regression use the driver's default packet
// size without changing the established datagram-only version matrix.
func connectUDPServer(t *testing.T, addr string, datagrams bool, handler http.HandlerFunc, config *quic.Config) goyla.ConnectUDPOptions {
	t.Helper()
	tcp := httptest.NewTLSServer(http.NotFoundHandler())
	roots := x509.NewCertPool()
	roots.AddCert(tcp.Certificate())
	cfg := &tls.Config{Certificates: tcp.TLS.Certificates, MinVersion: tls.VersionTLS13}
	tcp.Close()

	udp, err := net.ListenPacket("udp", addr)
	require.NoError(t, err)
	server := &http3.Server{
		TLSConfig: cfg, Handler: handler, EnableDatagrams: datagrams,
		IdleTimeout: 5 * time.Second, ReadHeaderTimeout: 3 * time.Second,
		QUICConfig: config,
		ConnContext: func(ctx context.Context, conn *quic.Conn) context.Context {
			if len(config.Versions) == 1 {
				assert.Equal(t, config.Versions[0], conn.ConnectionState().Version)
			}
			return ctx
		},
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(udp) }()
	t.Cleanup(func() {
		assert.NoError(t, server.Close())
		_ = udp.Close() // Serve may have already stopped reading this socket.
		select {
		case err := <-done:
			if !errors.Is(err, net.ErrClosed) {
				assert.ErrorIs(t, err, http.ErrServerClosed)
			}
		case <-time.After(3 * time.Second):
			t.Error("CONNECT-UDP peer did not stop")
		}
	})
	return goyla.ConnectUDPOptions{
		URL:       &url.URL{Scheme: "https", Host: udp.LocalAddr().String()},
		TLSConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
	}
}

// relayControl measures mixed returns or stops a capsule-only test relay.
type relayControl struct {
	datagrams    atomic.Int32
	capsules     atomic.Int32
	stall        atomic.Bool
	holdAfterFIN bool
	finObserved  atomic.Bool
	extensions   bool
}

// relayTestUDP forwards context-zero packets to one preselected test server.
// The two directions use independent buffers and stop together on teardown.
func relayTestUDP(t *testing.T, w http.ResponseWriter, r *http.Request, target *net.UDPAddr, datagrams bool) {
	t.Helper()
	relayPackets(t, w, r, target, datagrams, nil)
}

// relayPackets keeps the default test routes strict. Only a controlled
// datagram relay can carry oversized replies on the same CONNECT stream.
func relayPackets(t *testing.T, w http.ResponseWriter, r *http.Request, target *net.UDPAddr, datagrams bool, control *relayControl) {
	t.Helper()
	if !assert.True(t, target.IP.IsLoopback()) {
		return
	}
	udp, err := net.DialUDP("udp", nil, target)
	if !assert.NoError(t, err) {
		return
	}
	done := make(chan struct{})
	var stream *http3.Stream
	defer func() {
		assert.NoError(t, udp.Close())
		if stream == nil {
			return
		}
		select {
		case <-done:
			_ = stream.Close() // The peer may already have closed the tunnel.
		case <-time.After(3 * time.Second):
			t.Error("test relay writer did not stop")
		}
	}()
	if !assert.NoError(t, udp.SetDeadline(time.Now().Add(6*time.Second))) {
		return
	}
	streamer, ok := w.(http3.HTTPStreamer)
	if !assert.True(t, ok) {
		return
	}
	w.Header().Set(http3.CapsuleProtocolHeader, "?1")
	w.WriteHeader(http.StatusOK)
	if !assert.NoError(t, http.NewResponseController(w).Flush()) {
		return
	}
	stream = streamer.HTTPStream()
	go func() {
		defer close(done)
		if control != nil && control.extensions {
			// The next context-zero packet must still be readable after an
			// unknown capsule type and a datagram on a different context.
			writer := quicvarint.NewWriter(stream)
			if !assert.NoError(t, http3.WriteCapsule(writer, 0xface, []byte("extension"))) {
				return
			}
			if !assert.NoError(t, http3.WriteCapsule(writer, 0, []byte{1, 0xff})) {
				return
			}
		}
		var buf [2048]byte
		for {
			n, err := udp.Read(buf[1:])
			if err != nil {
				return
			}
			if datagrams {
				err = stream.SendDatagram(buf[:n+1])
				if control != nil {
					var tooLarge *quic.DatagramTooLargeError
					switch {
					case err == nil:
						control.datagrams.Add(1)
					case errors.As(err, &tooLarge):
						// The driver rejected the datagram before queueing it.
						// Preserve the full UDP payload and its context on this stream.
						err = http3.WriteCapsule(quicvarint.NewWriter(stream), 0, buf[:n+1])
						if err == nil {
							control.capsules.Add(1)
						}
					}
				}
			} else {
				err = http3.WriteCapsule(quicvarint.NewWriter(stream), 0, buf[:n+1])
			}
			if err != nil {
				return
			}
		}
	}()
	parser := http3.NewCapsuleParser(stream)
	for {
		var packet []byte
		if datagrams {
			packet, err = stream.ReceiveDatagram(r.Context())
		} else {
			kind, body, readErr := parser.Next()
			if errors.Is(readErr, io.EOF) && control != nil && control.holdAfterFIN {
				// Model a proxy that consumes the last capsule but never replies
				// with its own FIN. The client must bound its wait independently.
				control.finObserved.Store(true)
				select {
				case <-r.Context().Done():
				case <-time.After(4 * time.Second):
					t.Error("proxy still open after receiving the final capsule")
				}
				return
			}
			if readErr != nil || !assert.Zero(t, kind) || !assert.LessOrEqual(t, body.Remaining(), int64(2048)) {
				return
			}
			packet, err = io.ReadAll(body)
		}
		if err != nil || !assert.Greater(t, len(packet), 1) || !assert.Zero(t, packet[0]) {
			return
		}
		if control != nil && control.stall.Load() {
			// Stop consuming stream credit until the tunnel actually closes.
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
				t.Error("stalled CONNECT stream outlived the client")
			}
			return
		}
		if _, err := udp.Write(packet[1:]); err != nil {
			return
		}
	}
}

// TestConnectUDPReturnMTU sends a full-size origin handshake through a
// default-size proxy. Oversized return packets must not cost another POST.
func TestConnectUDPReturnMTU(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	var hits, tunnels atomic.Int32
	var carriers relayControl
	base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/write", r.URL.Path)
		body, err := io.ReadAll(io.LimitReader(r.Body, 6))
		if !assert.NoError(t, err) {
			return
		}
		assert.Equal(t, "Bilge", string(body))
		w.WriteHeader(http.StatusNoContent)
	})
	origin, err := url.Parse(base)
	require.NoError(t, err)
	target, err := net.ResolveUDPAddr("udp4", origin.Host)
	require.NoError(t, err)
	route := connectUDPServer(t, "127.0.0.1:0", true, func(w http.ResponseWriter, r *http.Request) {
		tunnels.Add(1)
		assert.Equal(t, "connect-udp", r.Proto)
		relayPackets(t, w, r, target, true, &carriers)
	}, &quic.Config{DisablePathMTUDiscovery: true})
	stats := &goyla.ConnStats{}
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
		HTTPVersion: goyla.HTTP3, Stats: stats, DialTimeout: 2 * time.Second,
	})
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	c, err = goyla.WithConnectUDP(c, route)
	require.NoError(t, err)
	_, status, err := c.Post("/write", []byte("Bilge"))
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, status)
	assert.Positive(t, carriers.capsules.Load(), "no oversized return packet carried by capsule")
	assert.Positive(t, carriers.datagrams.Load(), "small replies must still use datagrams")
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, int32(1), tunnels.Load())
	assert.Equal(t, int64(1), stats.Opened())
	assert.Equal(t, int64(1), stats.ProxyOpened())
}

// TestConnectUDPCapsuleOnly uses a datagram-capable proxy. The client must
// decline datagrams before CONNECT, not retry a failed application write.
func TestConnectUDPCapsuleOnly(t *testing.T) {
	for _, family := range []struct{ name, addr string }{
		{"IPv4", "127.0.0.1:0"}, {"IPv6", "[::1]:0"},
	} {
		t.Run(family.name, func(t *testing.T) {
			if family.name == "IPv6" && !hasUDP6Loopback(t) {
				t.Skip("IPv6 UDP loopback unavailable")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
			defer cancel()
			var hits, tunnels atomic.Int32
			payload := bytes.Repeat([]byte{0, 17, 254, 85, 68, 51, 34, 255}, 2048)
			_, base, der := http3LifecyclePeer(t, family.addr, quic.Config{}, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
				assert.False(t, conn.ConnectionState().Used0RTT)
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, fmt.Sprintf("/write/%d", hits.Add(1)), r.URL.Path)
				body, err := io.ReadAll(r.Body)
				if !assert.NoError(t, err) {
					return
				}
				assert.Equal(t, "Bilge", string(body))
				w.Header().Set(contentHeader, binaryType)
				_, err = w.Write(payload)
				assert.NoError(t, err)
			})
			origin, err := url.Parse(base)
			require.NoError(t, err)
			target, err := net.ResolveUDPAddr("udp", origin.Host)
			require.NoError(t, err)
			route := connectUDPServer(t, family.addr, true, func(w http.ResponseWriter, r *http.Request) {
				tunnels.Add(1)
				assert.Equal(t, "connect-udp", r.Proto)
				assert.Equal(t, "?1", r.Header.Get(http3.CapsuleProtocolHeader))
				peer, ok := w.(http3.Settingser)
				if !assert.True(t, ok) {
					return
				}
				select {
				case <-peer.ReceivedSettings():
					if !assert.False(t, peer.Settings().EnableDatagrams, "client advertised HTTP Datagrams") {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
				case <-ctx.Done():
					t.Error("no client SETTINGS")
					return
				}
				relayTestUDP(t, w, r, target, false)
			}, &quic.Config{DisablePathMTUDiscovery: true})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithResponse[[]byte](ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: goyla.HTTP3, ResponseFormat: goyla.FormatBinary, Stats: stats, DialTimeout: 2 * time.Second,
			})
			require.NoError(t, err)
			route.CapsuleOnly = true
			proxied, err := goyla.WithConnectUDP(c, route)
			require.NoError(t, err)
			route.CapsuleOnly = false // Do not change an existing pool's selection.
			proxied, err = proxied.WithCertificate(der, false)
			require.NoError(t, err)
			for i := 1; i <= 2; i++ {
				got, status, err := proxied.Copy().Post(fmt.Sprintf("/write/%d", i), []byte("Bilge"))
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, status)
				require.NotNil(t, got)
				require.True(t, bytes.Equal(payload, *got), "binary response changed")
			}
			assert.Equal(t, int32(2), hits.Load())
			assert.Equal(t, int32(1), tunnels.Load())
			assert.Equal(t, int64(1), stats.Opened())
			assert.Equal(t, int64(1), stats.ProxyOpened())
			cancel()
			require.Eventually(t, func() bool {
				return stats.Closed() == 1 && stats.ProxyClosed() == 1
			}, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// TestConnectUDP verifies nested TLS and QUIC, not just the proxy's 2xx.
func TestConnectUDP(t *testing.T) {
	for _, datagrams := range []bool{true, false} {
		t.Run(fmt.Sprintf("datagrams=%t", datagrams), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			var hits, tunnels atomic.Int32
			base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				assert.Equal(t, "/books", r.URL.Path)
				assert.Equal(t, "tr", r.Header.Get(fasthttp.HeaderAcceptLanguage))
				assert.Empty(t, r.Header.Get(proxyAuthHeader))
				_, err := io.WriteString(w, `{"success":true}`)
				assert.NoError(t, err)
			})
			origin, err := url.Parse(base)
			require.NoError(t, err)
			target, err := net.ResolveUDPAddr("udp4", origin.Host)
			require.NoError(t, err)
			route := connectUDPPeer(t, datagrams, func(w http.ResponseWriter, r *http.Request) {
				tunnels.Add(1)
				assert.Equal(t, http.MethodConnect, r.Method)
				assert.Equal(t, "connect-udp", r.Proto)
				assert.Equal(t, "/.well-known/masque/udp/127.0.0.1/"+origin.Port()+"/", r.URL.Path)
				assert.Equal(t, "?1", r.Header.Get(http3.CapsuleProtocolHeader))
				assert.Empty(t, r.Header.Get(fasthttp.HeaderAcceptLanguage))
				assert.Empty(t, r.Header.Get(proxyAuthHeader))
				relayTestUDP(t, w, r, target, datagrams)
			})
			// The request trace must identify the inner target, not the proxy.
			var selected atomic.Int32
			trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
				selected.Add(1)
				assert.Equal(t, "udp", info.Conn.RemoteAddr().Network())
				assert.Equal(t, origin.Host, info.Conn.RemoteAddr().String())
			}}
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(httptrace.WithClientTrace(ctx, trace), testLogger{}, false, base,
				goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			c.AddRequestHeader(fasthttp.HeaderAcceptLanguage, "tr").AddRequestHeader(proxyAuthHeader, "synthetic")
			proxied, err := goyla.WithConnectUDP(c, route)
			require.NoError(t, err)
			route.URL.Host = "127.0.0.1:0" // A validated route must not follow caller mutations.
			for _, client := range []goyla.Client{proxied, proxied.Copy()} {
				got, status, err := client.Get("/books")
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, status)
				assert.True(t, got.GetSuccess())
			}
			require.Equal(t, int32(2), hits.Load())
			require.Equal(t, int32(2), selected.Load())
			require.Equal(t, int32(1), tunnels.Load())
			assert.Equal(t, int64(1), stats.Opened())
			assert.Equal(t, int64(1), stats.ProxyOpened())

			// Changing the pin must detach the origin pool, not the proxy.
			_, _, err = proxied.Copy().WithFingerprint("wrong").Get("/blocked")
			require.Error(t, err)
			assert.NotErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, int32(2), tunnels.Load())
			assert.Equal(t, int32(2), hits.Load())
			cancel()
			require.Eventually(t, func() bool {
				return stats.Closed() == 1 && stats.ProxyClosed() == 1
			}, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// TestConnectUDPCapsuleFraming distinguishes an unknown extension from an
// invalid packet. Keep a reachable origin so any direct fallback is visible.
func TestConnectUDPCapsuleFraming(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	var hits atomic.Int32
	base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "/extensions", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	})
	origin, err := url.Parse(base)
	require.NoError(t, err)
	target, err := net.ResolveUDPAddr("udp4", origin.Host)
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		wire []byte
	}{
		{"empty-datagram", []byte{0, 0}},
		{"incomplete-context", []byte{0, 1, 0x40}},
		{"excessive-length", quicvarint.Append([]byte{0}, 65536)},
		{"truncated-extension", []byte{1, 3, 0}},
		{"truncated-packet", []byte{0, 3, 0}},
		{"extensions", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			life, stop := context.WithCancel(ctx)
			defer stop()
			var connects atomic.Int32
			route := connectUDPPeer(t, false, func(w http.ResponseWriter, r *http.Request) {
				connects.Add(1)
				if tc.wire == nil {
					relayPackets(t, w, r, target, false, &relayControl{extensions: true})
					return
				}
				w.Header().Set(http3.CapsuleProtocolHeader, "?1")
				w.WriteHeader(http.StatusOK)
				_, err := w.Write(tc.wire)
				if !assert.NoError(t, err) || !assert.NoError(t, http.NewResponseController(w).Flush()) {
					return
				}
				if strings.HasPrefix(tc.name, "truncated-") {
					return // A clean stream end interrupts the declared payload.
				}
				// Invalid framing must close the tunnel without waiting for EOF.
				select {
				case <-r.Context().Done():
				case <-life.Done():
				}
			})
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(life, testLogger{}, false, base, goyla.Options{
				HTTPVersion: goyla.HTTP3, Stats: stats, DialTimeout: 2 * time.Second,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			c, err = goyla.WithConnectUDP(c, route)
			require.NoError(t, err)
			before := hits.Load()
			_, status, err := c.Get("/" + tc.name)
			assert.Equal(t, int32(1), connects.Load())
			if tc.wire == nil {
				require.NoError(t, err)
				assert.Equal(t, http.StatusNoContent, status)
				assert.Equal(t, before+1, hits.Load())
				assert.Equal(t, int64(1), stats.ProxyOpened())
				return
			}
			require.Error(t, err)
			assert.NotErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, -1, status)
			assert.Equal(t, before, hits.Load())
			assert.Zero(t, stats.Opened())
			assert.Zero(t, stats.ProxyOpened())
		})
	}
}

// TestConnectUDPFailClosed keeps the origin reachable. Only an explicit
// direct copy or the unchanged original may ever reach its handler.
func TestConnectUDPFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var hits, connects atomic.Int32
	base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "/direct", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	})
	stats := &goyla.ConnStats{}
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	_, _, err = c.Get("/direct")
	require.NoError(t, err)

	for _, status := range []int{http.StatusForbidden, http.StatusTemporaryRedirect, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			route := connectUDPPeer(t, true, func(w http.ResponseWriter, r *http.Request) {
				connects.Add(1)
				assert.Equal(t, http.MethodConnect, r.Method)
				// Even 200 without Capsule-Protocol is not a UDP tunnel.
				w.WriteHeader(status)
			})
			proxied, err := goyla.WithConnectUDP(c, route)
			require.NoError(t, err)
			before := connects.Load()
			got, code, err := proxied.Copy().Get("/blocked")
			require.Error(t, err)
			assert.NotErrorIs(t, err, context.DeadlineExceeded)
			assert.Nil(t, got)
			assert.Equal(t, -1, code)
			assert.Equal(t, before+1, connects.Load())
			assert.Equal(t, int32(1), hits.Load())
		})
	}

	route := connectUDPPeer(t, true, func(http.ResponseWriter, *http.Request) {
		t.Error("untrusted proxy received a CONNECT request")
	})
	route.TLSConfig.RootCAs = x509.NewCertPool()
	blocked, err := goyla.WithConnectUDP(c, route)
	require.NoError(t, err)
	_, _, err = blocked.Get("/blocked")
	var unknown x509.UnknownAuthorityError
	require.ErrorAs(t, err, &unknown)
	_, err = goyla.DialWebSocket(ctx, blocked, "/blocked", goyla.WebSocketOptions{})
	require.Error(t, err)
	var dialErr *net.OpError
	assert.False(t, errors.As(err, &dialErr), "WebSocket must be rejected before a TCP dial")
	assert.Equal(t, int64(1), stats.Opened())
	assert.Zero(t, stats.ProxyOpened())

	direct, err := goyla.WithoutProxy(blocked)
	require.NoError(t, err)
	for _, client := range []goyla.Client{direct, c} {
		_, status, err := client.Get("/direct")
		require.NoError(t, err)
		assert.Equal(t, http.StatusNoContent, status)
	}
	assert.Equal(t, int32(3), hits.Load())
	assert.Equal(t, int64(2), stats.Opened())
}

// TestConnectUDPSharedDial keeps CONNECT pending while a second caller joins.
// The first caller's cancellation must not abandon the pool's handshake.
func TestConnectUDPSharedDial(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var hits, tunnels atomic.Int32
	base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "/survivor", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	})
	origin, err := url.Parse(base)
	require.NoError(t, err)
	target, err := net.ResolveUDPAddr("udp4", origin.Host)
	require.NoError(t, err)
	pending, release := make(chan struct{}), make(chan struct{})
	route := connectUDPPeer(t, true, func(w http.ResponseWriter, r *http.Request) {
		if !assert.Equal(t, int32(1), tunnels.Add(1), "duplicate CONNECT") {
			return
		}
		close(pending)
		select {
		case <-release:
			relayTestUDP(t, w, r, target, true)
		case <-r.Context().Done():
			t.Error("shared CONNECT canceled by the departing stream")
		case <-ctx.Done():
		}
	})

	first, stop := context.WithCancel(ctx)
	defer stop()
	departed := make(chan error, 1)
	// Only the ordinary GET inherits this trace. Keep the proxy blocked until
	// the canceled JSONL call returns, so it cannot acquire a request stream.
	var selections atomic.Int32
	trace := &httptrace.ClientTrace{GetConn: func(string) {
		if selections.Add(1) != 1 {
			return
		}
		stop()
		select {
		case err := <-departed:
			assert.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Error("canceled stream still waiting for the shared dial")
		}
		close(release)
	}}
	stats := &goyla.ConnStats{}
	c, err := goyla.NewClientWithOptions(httptrace.WithClientTrace(ctx, trace), testLogger{}, false, base,
		goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	proxied, err := goyla.WithConnectUDP(c, route)
	require.NoError(t, err)
	go func() {
		departed <- goyla.StreamJSONL(first, proxied, "/departing", func(int) error {
			return errors.New("canceled stream received a row")
		})
	}()
	select {
	case <-pending:
	case err := <-departed:
		t.Fatalf("stream ended before CONNECT: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, status, err := proxied.Copy().Get("/survivor")
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, status)
	assert.Equal(t, int32(1), selections.Load())
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, int32(1), tunnels.Load())
	assert.Equal(t, int64(1), stats.ProxyOpened())
}

// TestConnectUDPIdleClose checks the origin's actual close reason. A local
// counter alone cannot show that the relay forwarded the final QUIC packet.
func TestConnectUDPIdleClose(t *testing.T) {
	for _, mode := range []string{"datagram", "capsule", "capsule-no-fin"} {
		t.Run(mode, func(t *testing.T) {
			datagrams := mode == "datagram"
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			var peer atomic.Pointer[quic.Conn]
			_, base, der := http3LifecyclePeer(t, "127.0.0.1:0", quic.Config{}, func(w http.ResponseWriter, r *http.Request, conn *quic.Conn) {
				assert.True(t, peer.CompareAndSwap(nil, conn), "request repeated")
				w.WriteHeader(http.StatusNoContent)
			})
			origin, err := url.Parse(base)
			require.NoError(t, err)
			target, err := net.ResolveUDPAddr("udp4", origin.Host)
			require.NoError(t, err)
			finished := make(chan struct{}, 1)
			var control *relayControl
			if mode == "capsule-no-fin" {
				control = &relayControl{holdAfterFIN: true}
			}
			route := connectUDPPeer(t, true, func(w http.ResponseWriter, r *http.Request) {
				relayPackets(t, w, r, target, datagrams, control)
				finished <- struct{}{}
			})
			route.CapsuleOnly = !datagrams
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: goyla.HTTP3, Stats: stats, MaxIdleConnDuration: 250 * time.Millisecond,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			c, err = goyla.WithConnectUDP(c, route)
			require.NoError(t, err)
			_, status, err := c.Get("/warm")
			require.NoError(t, err)
			require.Equal(t, http.StatusNoContent, status)
			require.NotNil(t, peer.Load())

			// The owner stays live. The peer's own idle timeout is five seconds.
			limit, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			remote := peer.Load().Context()
			select {
			case <-remote.Done():
				var app *quic.ApplicationError
				require.ErrorAs(t, context.Cause(remote), &app)
				assert.True(t, app.Remote)
				assert.Equal(t, quic.ApplicationErrorCode(http3.ErrCodeNoError), app.ErrorCode)
			case <-limit.Done():
				t.Fatal("origin did not receive the idle connection close")
			}
			select {
			case <-finished:
			case <-limit.Done():
				t.Fatal("proxy was not released within the drain bound")
			}
			if control != nil {
				assert.True(t, control.finObserved.Load(), "proxy did not receive a clean stream FIN")
			}
			require.Eventually(t, func() bool {
				return stats.Closed() == 1 && stats.ProxyClosed() == 1
			}, time.Second, 10*time.Millisecond)
			assert.Equal(t, int64(1), stats.Opened())
			assert.Equal(t, int64(1), stats.ProxyOpened())
			require.NoError(t, ctx.Err())
		})
	}
}

// creditSignal observes the first CONNECT stream's flow-control signal only.
// No packet bytes or event objects are stored or logged.
type creditSignal chan struct{}

// AddProducer gives each producer a nonblocking signal sink.
func (s creditSignal) AddProducer() qlogwriter.Recorder { return s }

// Close has no resources to flush. Other producers may still signal.
func (s creditSignal) Close() error { return nil }

// RecordEvent signals when the peer has exhausted CONNECT stream credit.
func (s creditSignal) RecordEvent(event qlogwriter.Event) {
	packet, ok := event.(qlog.PacketReceived)
	if !ok {
		return
	}
	for _, frame := range packet.Frames {
		if blocked, ok := frame.Frame.(*qlog.StreamDataBlockedFrame); ok && blocked.StreamID == 0 {
			select {
			case s <- struct{}{}:
			default:
			}
		}
	}
}

// TestConnectUDPStalledWriter cancels a live client only after the proxy
// observes exhaustion of its receive window. Both QUIC hops must unblock.
func TestConnectUDPStalledWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	owner, shutdown := context.WithCancel(ctx)
	defer shutdown()
	var hits, tunnels atomic.Int32
	base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "/warm", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	})
	origin, err := url.Parse(base)
	require.NoError(t, err)
	target, err := net.ResolveUDPAddr("udp4", origin.Host)
	require.NoError(t, err)
	var control relayControl
	blocked := make(creditSignal, 1)
	released := make(chan struct{}, 1)
	route := connectUDPServer(t, "127.0.0.1:0", true, func(w http.ResponseWriter, r *http.Request) {
		if !assert.Equal(t, int32(1), tunnels.Add(1)) {
			return
		}
		relayPackets(t, w, r, target, false, &control)
		released <- struct{}{}
	}, &quic.Config{
		InitialStreamReceiveWindow: 8 << 10, MaxStreamReceiveWindow: 8 << 10,
		Tracer: func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace { return blocked },
	})
	route.CapsuleOnly = true
	stats := &goyla.ConnStats{}
	c, err := goyla.NewClientWithOptions(owner, testLogger{}, false, base, goyla.Options{HTTPVersion: goyla.HTTP3, Stats: stats})
	require.NoError(t, err)
	c, err = c.WithCertificate(der, false)
	require.NoError(t, err)
	c, err = goyla.WithConnectUDP(c, route)
	require.NoError(t, err)
	_, status, err := c.Get("/warm")
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, status)
	require.Empty(t, blocked)

	control.stall.Store(true)
	result := make(chan error, 1)
	go func() {
		_, _, err := c.Copy().Post("/upload", make([]byte, 128<<10))
		result <- err
	}()
	select {
	case <-blocked:
	case err := <-result:
		t.Fatalf("upload ended before stream credit ran out: %v", err)
	case <-ctx.Done():
		t.Fatal("no CONNECT stream credit signal")
	}
	shutdown()
	limit, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-limit.Done():
		t.Fatal("upload did not return on shutdown")
	}
	select {
	case <-released:
	case <-limit.Done():
		t.Fatal("proxy still blocked after owner shutdown")
	}
	require.Eventually(t, func() bool {
		return stats.Closed() == 1 && stats.ProxyClosed() == 1
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, int64(1), stats.Opened())
	assert.Equal(t, int64(1), stats.ProxyOpened())
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, int32(1), tunnels.Load())
}

// TestConnectUDPSetupCancellation holds the CONNECT response until owner
// cancellation. Returning to the caller alone must not leave the dial running.
func TestConnectUDPSetupCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	closed := make(chan struct{}, 1)
	route := connectUDPPeer(t, true, func(_ http.ResponseWriter, r *http.Request) {
		cancel()
		select {
		case <-r.Context().Done():
			closed <- struct{}{}
		case <-time.After(2 * time.Second):
			t.Error("proxy still waiting after cancellation")
		}
	})
	base, _ := protocolServer(t, goyla.HTTP3, func(http.ResponseWriter, *http.Request) {
		t.Error("direct connection during canceled tunnel setup")
	})
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
		HTTPVersion: goyla.HTTP3, DialTimeout: 4 * time.Second,
	})
	require.NoError(t, err)
	proxied, err := goyla.WithConnectUDP(c, route)
	require.NoError(t, err)
	_, code, err := proxied.Get("/blocked")
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, -1, code)
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("canceled dial did not close the proxy stream")
	}
}

// TestConnectUDPDialBudget stalls either CONNECT or the first inner packet.
// The client's lifetime must survive the setup deadline and no origin request
// may escape the failed tunnel.
func TestConnectUDPDialBudget(t *testing.T) {
	for _, phase := range []string{"connect", "inner"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			var hits, connects atomic.Int32
			base, der := protocolServer(t, goyla.HTTP3, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				assert.Equal(t, "/direct", r.URL.Path)
				w.WriteHeader(http.StatusNoContent)
			})
			stalled, closed := make(chan struct{}), make(chan struct{})
			route := connectUDPPeer(t, true, func(w http.ResponseWriter, r *http.Request) {
				if !assert.Equal(t, int32(1), connects.Add(1)) {
					return
				}
				if phase == "inner" {
					w.Header().Set(http3.CapsuleProtocolHeader, "?1")
					w.WriteHeader(http.StatusOK)
					if !assert.NoError(t, http.NewResponseController(w).Flush()) {
						return
					}
					// Observe the Initial without forwarding it. The proxy is
					// alive but cannot complete the origin handshake for us.
					kind, body, err := http3.NewCapsuleParser(r.Body).Next()
					if !assert.NoError(t, err) || !assert.Zero(t, kind) {
						return
					}
					assert.GreaterOrEqual(t, body.Remaining(), int64(1201))
				}
				close(stalled)
				select {
				case <-r.Context().Done():
					close(closed)
				case <-ctx.Done():
					t.Error("CONNECT survived the dial budget")
				}
			})
			route.CapsuleOnly = true
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, base, goyla.Options{
				HTTPVersion: goyla.HTTP3, Stats: stats, DialTimeout: 500 * time.Millisecond,
				MaxConnWaitTimeout: 3 * time.Second,
			})
			require.NoError(t, err)
			c, err = c.WithCertificate(der, false)
			require.NoError(t, err)
			proxied, err := goyla.WithConnectUDP(c, route)
			require.NoError(t, err)
			got, status, err := proxied.Post("/blocked", []byte("Bilge"))
			select {
			case <-stalled:
			default:
				t.Fatal("request did not reach the intended setup phase")
			}
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Nil(t, got)
			assert.Equal(t, -1, status)
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("dial returned but left the proxy stream open")
			}
			require.NoError(t, ctx.Err())
			assert.Equal(t, int32(1), connects.Load())
			assert.Zero(t, hits.Load())
			assert.Zero(t, stats.Opened())
			assert.Zero(t, stats.ProxyOpened())
			_, status, err = c.Get("/direct")
			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, status)
			assert.Equal(t, int32(1), hits.Load())
		})
	}
}

// TestConnectUDPRequiresExtendedConnect verifies that a plain H3 server
// cannot receive a CONNECT request before it enables Extended CONNECT.
func TestConnectUDPRequiresExtendedConnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tcp := httptest.NewTLSServer(http.NotFoundHandler())
	roots := x509.NewCertPool()
	roots.AddCert(tcp.Certificate())
	cfg := http3.ConfigureTLSConfig(&tls.Config{Certificates: tcp.TLS.Certificates, MinVersion: tls.VersionTLS13})
	tcp.Close()
	ln, err := quic.ListenAddr("127.0.0.1:0", cfg, &quic.Config{MaxIdleTimeout: 3 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ln.Close()) })
	result := make(chan error, 1)
	go func() {
		conn, err := ln.Accept(ctx)
		if err != nil {
			result <- err
			return
		}
		defer func() { _ = conn.CloseWithError(0, "") }() // A client refusal normally closes first.
		control, err := conn.OpenUniStreamSync(ctx)
		if err == nil {
			// Control stream, SETTINGS frame, zero-length settings payload.
			_, err = control.Write([]byte{0, 4, 0})
		}
		if err != nil {
			result <- err
			return
		}
		_, err = conn.AcceptStream(ctx)
		var closed *quic.ApplicationError
		if errors.As(err, &closed) && closed.Remote {
			result <- nil
			return
		}
		result <- errors.New("expected the peer to close without sending CONNECT")
	}()
	c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, "https://127.0.0.1:443", goyla.Options{HTTPVersion: goyla.HTTP3})
	require.NoError(t, err)
	c, err = goyla.WithConnectUDP(c, goyla.ConnectUDPOptions{
		URL: &url.URL{Scheme: "https", Host: ln.Addr().String()}, TLSConfig: &tls.Config{RootCAs: roots},
	})
	require.NoError(t, err)
	_, status, err := c.Get("/blocked")
	require.Error(t, err)
	assert.NotErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, -1, status)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("proxy did not observe shutdown")
	}
}

// TestConnectUDPAdmission distinguishes an invalid target from a proxy that
// completes TLS but never grants credit for a CONNECT request stream.
func TestConnectUDPAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var handshakes, requests atomic.Int32
	route := connectUDPServer(t, "127.0.0.1:0", true, func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}, &quic.Config{MaxIncomingStreams: -1})
	route.TLSConfig.VerifyConnection = func(state tls.ConnectionState) error {
		assert.Equal(t, http3.NextProtoH3, state.NegotiatedProtocol)
		handshakes.Add(1)
		return nil
	}
	for _, tc := range []struct{ name, authority string }{
		{"zero-port", "127.0.0.1:0"}, {"invalid-port", "127.0.0.1:65536"},
		{"empty-label", "localhost...:443"}, {"no-credit", "127.0.0.1:443"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats := &goyla.ConnStats{}
			c, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, "https://"+tc.authority, goyla.Options{
				HTTPVersion: goyla.HTTP3, Stats: stats, DialTimeout: 500 * time.Millisecond,
			})
			require.NoError(t, err)
			c, err = goyla.WithConnectUDP(c, route)
			require.NoError(t, err)
			_, status, err := c.Get("/blocked")
			require.Error(t, err)
			if tc.name == "no-credit" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Equal(t, int32(1), handshakes.Load())
			} else {
				assert.NotErrorIs(t, err, context.DeadlineExceeded)
				assert.Zero(t, handshakes.Load())
			}
			assert.Equal(t, -1, status)
			assert.Zero(t, requests.Load())
			assert.Zero(t, stats.Opened())
			assert.Zero(t, stats.ProxyOpened())
			require.NoError(t, ctx.Err())
		})
	}
}

// TestConnectUDPOptions rejects incompatible transports and ambiguous
// proxy identities before opening a socket.
func TestConnectUDPOptions(t *testing.T) {
	u := &url.URL{Scheme: "https", Host: "127.0.0.1:443"}
	for _, version := range []goyla.HTTPVersion{goyla.HTTP1, goyla.HTTP2, goyla.HTTP3} {
		c, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, u.String(), goyla.Options{HTTPVersion: version})
		require.NoError(t, err)
		if version != goyla.HTTP3 {
			_, err = goyla.WithConnectUDP(c, goyla.ConnectUDPOptions{URL: u})
			require.Error(t, err)
			continue
		}
		for _, opts := range []goyla.ConnectUDPOptions{
			{}, {URL: &url.URL{Scheme: "http", Host: u.Host}},
			{URL: &url.URL{Scheme: "https", Host: u.Host, User: url.User("Alp")}},
			{URL: &url.URL{Scheme: "https", Host: u.Host, Path: "/other"}},
			{URL: u, TLSConfig: &tls.Config{InsecureSkipVerify: true}},
			{URL: u, TLSConfig: &tls.Config{MaxVersion: tls.VersionTLS12}},
			{URL: u, TLSConfig: &tls.Config{ServerName: "localhost"}},
		} {
			_, err = goyla.WithConnectUDP(c, opts)
			require.Error(t, err)
		}
	}
}
