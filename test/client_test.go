package test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testLogger accepts the three client events without writing response data.
type testLogger struct{}

func (testLogger) Info(string, string, ...any)  {}
func (testLogger) Warn(string, string, ...any)  {}
func (testLogger) Error(string, string, ...any) {}

type scopedLogger struct {
	testLogger
	name, version string
}

// WithIN records the scope requested by the client constructor.
func (l *scopedLogger) WithIN(name, version string) *scopedLogger {
	l.name, l.version = name, version
	return l
}

// TestRest_Unauthorized checks the legacy message and logger scope together.
func TestRest_Unauthorized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "denied", http.StatusUnauthorized)
	}))
	t.Cleanup(srv.Close)

	logger := &scopedLogger{}
	client, err := http_client.NewClient(t.Context(), logger, false, srv.URL)
	require.NoError(t, err)
	assert.Equal(t, "go-http-client", logger.name)
	assert.Equal(t, http_client.Version, logger.version)

	response, status, err := client.Get("/")
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, status)
	assert.Equal(t, &http_client.Response{Message: new("unauthorized")}, response)
}

// TestRest_Fingerprint checks pinning in addition to standard TLS verification.
func TestRest_Fingerprint(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	raw := srv.Certificate().Raw
	sum := sha256.Sum256(raw)
	pin := hex.EncodeToString(sum[:])
	sum[0] ^= 1
	for _, tc := range []struct {
		name, fingerprint string
		trust, success    bool
	}{
		{"matching leaf", pin, true, true},
		{"different leaf", hex.EncodeToString(sum[:]), true, false},
		{"empty pin", "", true, true},
		{"untrusted leaf", pin, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
			require.NoError(t, err)
			if tc.trust {
				client, err = client.WithCertificate(raw, false)
				require.NoError(t, err)
			}

			_, status, err := client.WithFingerprint(tc.fingerprint).Get("/")
			if !tc.success {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, status)
		})
	}
}

// TestRest_ClientIdentity checks the headers received on the wire in both modes.
func TestRest_ClientIdentity(t *testing.T) {
	const clientHeader = "Client"
	for _, tc := range []struct {
		name, customName, prefix string
	}{
		{"default", "", "go-http-client/"},
		{"custom", "example", "go-http-client/example/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.prefix + http_client.Version
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, want, r.Header.Get(clientHeader))
				assert.Equal(t, want+" ("+runtime.GOOS+";"+runtime.GOARCH+")", r.UserAgent())
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)

			client, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
			require.NoError(t, err)
			if tc.customName != "" {
				client = client.WithCustomName(tc.customName)
			}

			_, status, err := client.Get("/")
			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, status)
		})
	}
}
