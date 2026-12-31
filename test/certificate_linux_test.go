package test

import (
	"bytes"
	"context"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/require"
)

// TestCertificatePoolFailure checks that a failed trust update cannot disable
// verification on the next TLS configuration built from the same client.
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
}
