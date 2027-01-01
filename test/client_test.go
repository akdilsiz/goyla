package test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/akdilsiz/goyla"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testLogger accepts the three client events without writing response data.
type testLogger struct{}

func (testLogger) Info(string, string, ...any)  {}
func (testLogger) Warn(string, string, ...any)  {}
func (testLogger) Error(string, string, ...any) {}

type scopedLogger struct {
	diagnosticLog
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
	client, err := goyla.NewClient(t.Context(), logger, false, srv.URL)
	require.NoError(t, err)
	assert.Equal(t, "goyla", logger.name)
	assert.Equal(t, goyla.Version, logger.version)

	response, status, err := client.Get("/")
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, status)
	assert.Equal(t, &goyla.Response{Message: new("unauthorized")}, response)
	require.Len(t, logger.lines, 1)
	assert.Regexp(t, `^goyla response `, logger.lines[0])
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
			client, err := goyla.NewClient(t.Context(), testLogger{}, false, srv.URL)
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

// TestRest_ClientIdentity checks both headers and the stable log service name.
func TestRest_ClientIdentity(t *testing.T) {
	const clientHeader = "Client"
	for _, tc := range []struct {
		name, customName, prefix string
	}{
		{"default", "", "goyla/"},
		{"custom", "example", "goyla/example/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.prefix + goyla.Version
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, want, r.Header.Get(clientHeader))
				assert.Equal(t, want+" ("+runtime.GOOS+";"+runtime.GOARCH+")", r.UserAgent())
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)

			logger := &diagnosticLog{}
			client, err := goyla.NewClient(t.Context(), logger, true, srv.URL)
			require.NoError(t, err)
			if tc.customName != "" {
				client = client.WithCustomName(tc.customName)
			}

			_, status, err := client.Get("/")
			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, status)
			require.Len(t, logger.lines, 2)
			assert.Regexp(t, `^goyla RoundTrip `, logger.lines[0])
			assert.Regexp(t, `^goyla response `, logger.lines[1])
		})
	}
}

// TestPing checks the same path, headers, typed result and error contract as Get.
func TestPing(t *testing.T) {
	const (
		probeHeader  = "X-Probe"
		lengthHeader = "Content-Length"
	)
	for _, status := range []int{http.StatusOK, http.StatusUnauthorized, http.StatusMethodNotAllowed, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodHead, r.Method)
				assert.Equal(t, "/api/health?probe=1", r.URL.RequestURI())
				assert.Equal(t, "ready", r.Header.Get(probeHeader))
				assert.Zero(t, r.ContentLength)
				// The GET representation has a length, but HEAD returns no bytes.
				w.Header().Set(lengthHeader, "2048")
				w.WriteHeader(status)
			}))
			t.Cleanup(srv.Close)
			base, err := goyla.NewClientWithResponse[userResponse](t.Context(), testLogger{}, false, srv.URL+"/api", goyla.Options{ResponseFormat: goyla.FormatXML})
			require.NoError(t, err)
			got, code, err := base.Copy().AddRequestHeader(probeHeader, "ready").Ping("/health?probe=1")
			require.NoError(t, err)
			assert.Equal(t, status, code)
			assert.Equal(t, &userResponse{}, got)
		})
	}
}

// TestPingOptionalPath checks base URL preservation, pointer paths and local rejection.
func TestPingOptionalPath(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assert.Equal(t, http.MethodHead, r.Method)
		switch r.URL.RequestURI() {
		case "/api":
			w.WriteHeader(http.StatusNoContent)
		case "/api/health":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	c, err := goyla.NewClient(t.Context(), testLogger{}, false, srv.URL+"/api")
	require.NoError(t, err)
	var missing *string
	for _, tc := range []struct {
		name string
		path any
		want int
	}{
		{"nil", nil, http.StatusNoContent},
		{"nil pointer", missing, http.StatusNoContent},
		{"empty", "", http.StatusNoContent},
		{"string", "/health", http.StatusOK},
		{"pointer", new("/health"), http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, status, err := c.Ping(tc.path)
			require.NoError(t, err)
			assert.Equal(t, tc.want, status)
			assert.Equal(t, &goyla.Response{}, resp)
		})
	}

	resp, status, err := c.Ping(42)
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, -1, status)
	assert.Equal(t, int32(5), calls.Load())
}
