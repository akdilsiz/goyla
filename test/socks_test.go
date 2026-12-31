package test

import (
	"bufio"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSOCKSProxy verifies the destination sent on the wire without resolving
// it locally. The fixture answers the tunneled HTTP request on the same socket.
func TestSOCKSProxy(t *testing.T) {
	for _, tc := range []struct {
		scheme     string
		auth, deny bool
	}{
		{"socks5", false, false}, {"socks5h", true, false}, {"socks5", true, true},
	} {
		t.Run(tc.scheme, func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = listener.Close() })
			name, password := rand.Text(), rand.Text()
			u := &url.URL{Scheme: tc.scheme, Host: listener.Addr().String()}
			if tc.auth {
				u.User = url.UserPassword(name, password)
			}
			finished := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					finished <- err
					return
				}
				defer func() { _ = conn.Close() }()
				if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
					finished <- err
					return
				}
				finished <- serveSOCKS(conn, tc.auth, tc.deny, name, password)
			}()
			base, err := http_client.NewClient(t.Context(), testLogger{}, false, "http://localhost:8181")
			require.NoError(t, err)
			got, status, err := base.Copy().WithProxy(u).Post("/items", nil)
			if tc.deny {
				assert.Error(t, err)
				assert.Nil(t, got)
				assert.Equal(t, -1, status)
			} else {
				require.NoError(t, err)
				assert.Equal(t, http.StatusOK, status)
				assert.True(t, got.GetSuccess())
			}
			select {
			case err := <-finished:
				require.NoError(t, err)
			case <-time.After(4 * time.Second):
				t.Fatal("SOCKS fixture timed out")
			}
		})
	}
}

// serveSOCKS checks the SOCKS5 greeting, optional authentication and CONNECT address.
func serveSOCKS(c net.Conn, auth, deny bool, name, password string) error {
	hello := []byte{5, 1, 0}
	method := byte(0)
	if auth {
		hello = []byte{5, 2, 0, 2}
		method = 2
	}
	if err := expectBytes(c, hello); err != nil {
		return err
	}
	if _, err := c.Write([]byte{5, method}); err != nil {
		return err
	}
	if auth {
		packet := append([]byte{1, byte(len(name))}, name...)
		packet = append(packet, byte(len(password)))
		packet = append(packet, password...)
		if err := expectBytes(c, packet); err != nil {
			return err
		}
		if deny {
			_, err := c.Write([]byte{1, 1})
			return err
		}
		if _, err := c.Write([]byte{1, 0}); err != nil {
			return err
		}
	}
	// Domain address, localhost, port 8181 in network order.
	if err := expectBytes(c, []byte("\x05\x01\x00\x03\x09localhost\x1f\xf5")); err != nil {
		return err
	}
	if _, err := c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0}); err != nil {
		return err
	}
	req, err := http.ReadRequest(bufio.NewReader(c))
	if err != nil {
		return err
	}
	defer func() { _ = req.Body.Close() }()
	if req.Method != http.MethodPost || req.URL.Path != "/items" || req.Header.Get(proxyAuthHeader) != "" {
		return errors.New("unexpected tunneled request")
	}
	_, err = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 16\r\nConnection: close\r\n\r\n{\"success\":true}")
	return err
}

// expectBytes compares a complete frame without exposing its contents in errors.
func expectBytes(r io.Reader, want []byte) error {
	got := make([]byte, len(want))
	if _, err := io.ReadFull(r, got); err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(got, want) != 1 {
		return errors.New("unexpected SOCKS frame")
	}
	return nil
}
