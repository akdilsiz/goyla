package test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCertificatePoolFailure checks that failed trust updates cannot disable
// verification or leave a previous opt-out active after a strict request.
func TestCertificatePoolFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// x509 caches system roots. Start with a fresh cache and point both root
	// sources at an empty directory: reading it as a file must return EISDIR.
	if os.Getenv("HTTP_CLIENT_POOL_TEST") != "child" {
		binary, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.CommandContext(ctx, binary, "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Dir = t.TempDir()
		cmd.Env = []string{"HTTP_CLIENT_POOL_TEST=child", "SSL_CERT_FILE=.", "SSL_CERT_DIR=."}
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: "+t.Name()+"/WithCertificate ")
		require.Contains(t, string(out), "--- PASS: "+t.Name()+"/WithCertificateFile ")
		require.Contains(t, string(out), "--- PASS: "+t.Name()+"/RestoreVerification ")
		return
	}

	srv := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	der := srv.Certificate().Raw
	for _, method := range []string{"WithCertificate", "WithCertificateFile"} {
		t.Run(method, func(t *testing.T) {
			c, err := http_client.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)

			var updated http_client.Client
			if method == "WithCertificate" {
				updated, err = c.WithCertificate(der, true)
			} else {
				updated, err = c.WithCertificateFile(bytes.NewReader(der), true)
			}
			require.ErrorIs(t, err, syscall.EISDIR)
			require.Nil(t, updated)

			// Rebuilding TLS exposes a leaked skip-verify flag even if the
			// failed call left the previous transport untouched.
			_, status, err := c.WithFingerprint("").Ping(nil)
			var rootsErr x509.SystemRootsError
			require.ErrorAs(t, err, &rootsErr)
			require.ErrorIs(t, rootsErr.Err, syscall.EISDIR)
			require.Equal(t, -1, status)
		})
	}

	t.Run("RestoreVerification", checkRestoreVerification)
}

// checkRestoreVerification exercises both a warm connection and a new handshake
// in the child process whose system root cache started with a load failure.
func checkRestoreVerification(t *testing.T) {
	// Use a different trust anchor so normal verification must reject the peer.
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	anchor := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Unix(1, 0),
		NotAfter:              time.Unix(4102444800, 0),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, anchor, anchor, pub, key)
	require.NoError(t, err)

	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	for _, tc := range []struct {
		name string
		file bool
		fail string
	}{
		{"WithCertificate/pool", false, "pool"},
		{"WithCertificate/parse", false, "parse"},
		{"WithCertificateFile/pool", true, "pool"},
		{"WithCertificateFile/parse", true, "parse"},
		{"WithCertificateFile/read", true, "read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			// A missing file plus the empty test directory yields an empty pool.
			t.Setenv("SSL_CERT_FILE", "absent")
			c, err := http_client.NewClient(ctx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			_, err = c.WithCertificate(der, true)
			require.NoError(t, err)
			_, status, err := c.Ping(nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusNoContent, status)
			before := hits.Load()

			raw := srv.Certificate().Raw
			switch tc.fail {
			case "pool":
				t.Setenv("SSL_CERT_FILE", ".")
			case "parse":
				raw = []byte("invalid DER")
			}
			var updated http_client.Client
			switch {
			case tc.fail == "read":
				updated, err = c.WithCertificateFile(iotest.ErrReader(io.ErrUnexpectedEOF), false)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			case tc.file:
				updated, err = c.WithCertificateFile(bytes.NewReader(raw), false)
			default:
				updated, err = c.WithCertificate(raw, false)
			}
			require.Error(t, err)
			require.Nil(t, updated)
			if tc.fail == "pool" {
				require.ErrorIs(t, err, syscall.EISDIR)
			}

			for _, fresh := range []bool{false, true} {
				if fresh {
					c = c.WithFingerprint("")
				}
				_, status, err = c.Ping(nil)
				var untrusted x509.UnknownAuthorityError
				assert.ErrorAs(t, err, &untrusted, "fresh handshake: %t", fresh)
				assert.Equal(t, -1, status)
			}
			assert.Equal(t, before, hits.Load(), "unverified request reached the handler")
		})
	}
}
