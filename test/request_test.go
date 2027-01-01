package test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRequestHeaders verifies that copy-specific edits never leak to the base client.
func TestRequestHeaders(t *testing.T) {
	const (
		modeHeader    = "X-Mode"
		contentType   = "Content-Type"
		sessionHeader = "X-Otc-Session"
		tokenHeader   = "X-Api-Token"
		secretHeader  = "X-Api-Secret"
	)
	payload := []byte{0, 1, 255}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/binary" {
			assert.Equal(t, "application/octet-stream; charset=utf-8", r.Header.Get(contentType))
			assert.Empty(t, r.Header.Get(modeHeader))
			assert.Equal(t, "example-session", r.Header.Get(sessionHeader))
			assert.Equal(t, "example-token", r.Header.Get(tokenHeader))
			assert.Equal(t, "example-secret", r.Header.Get(secretHeader))
			data, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, payload, data)
		} else {
			assert.Equal(t, "application/json; charset=utf-8", r.Header.Get(contentType))
			assert.Equal(t, "base", r.Header.Get(modeHeader))
			for _, key := range []string{sessionHeader, tokenHeader, secretHeader} {
				assert.Empty(t, r.Header.Get(key))
			}
		}
		_, _ = io.WriteString(w, `{"success":true}`)
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	base.JSON(map[string]string{modeHeader: "base"})
	c := base.Copy().Binary(map[string]string{modeHeader: "copy"}).RemoveRequestHeader(modeHeader)
	c.AddRequestHeader(sessionHeader, "example-session").
		AddRequestHeader(tokenHeader, "example-token").
		AddRequestHeader(secretHeader, "example-secret")

	resp, status, err := c.Post("/binary", payload)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.True(t, resp.GetSuccess())

	resp, status, err = base.Get("/base")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.True(t, resp.GetSuccess())
}

// TestInvalidResponseTarget ensures invalid bindings fall back to generic data.
func TestInvalidResponseTarget(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"name":"Bilge"}}`)
	}))
	t.Cleanup(srv.Close)
	base, err := goyla.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	var target user
	for _, c := range []goyla.Client{
		base.WithCustomResponse(&target),
		base.Copy().WithCustomResponse(&target).WithCustomResponse(user{}),
	} {
		resp, status, err := c.Get("/")
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, map[string]any{"name": "Bilge"}, resp.GetDataFromPointer())
		assert.Equal(t, user{}, target)
	}
}

// TestInvalidURLAndJSON distinguishes constructor and response decoding failures.
func TestInvalidURLAndJSON(t *testing.T) {
	c, err := goyla.NewClient(t.Context(), testLogger{}, false, "http://[invalid")
	var parseErr *url.Error
	require.ErrorAs(t, err, &parseErr)
	assert.Nil(t, c)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{`)
	}))
	t.Cleanup(srv.Close)
	c, err = goyla.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	result, status, err := c.Get("/")
	var syntaxErr *json.SyntaxError
	assert.ErrorAs(t, err, &syntaxErr)
	assert.Nil(t, result)
	assert.Equal(t, -1, status)
}

// TestCertificateReader checks reader failures, invalid DER and HTTPS with an explicit pin.
func TestCertificateReader(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"name":"Bilge"}`)
	}))
	t.Cleanup(srv.Close)
	base, err := goyla.NewClientWithResponse[user](t.Context(), testLogger{}, false, srv.URL, goyla.Options{})
	require.NoError(t, err)

	c, err := base.Copy().WithCertificateFile(iotest.ErrReader(io.ErrUnexpectedEOF), false)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Nil(t, c)
	c, err = base.Copy().WithCertificateFile(bytes.NewReader([]byte("invalid")), false)
	assert.Error(t, err)
	assert.Nil(t, c)
	c, err = base.Copy().WithCertificate([]byte("invalid"), false)
	assert.Error(t, err)
	assert.Nil(t, c)

	der := srv.Certificate().Raw
	pin := sha256.Sum256(der)
	c, err = base.Copy().WithFingerprint(hex.EncodeToString(pin[:])).WithCertificateFile(bytes.NewReader(der), false)
	require.NoError(t, err)
	got, status, err := c.Get("/")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, &user{Name: "Bilge"}, got)

	_, _, err = base.Get("/")
	assert.Error(t, err, "the original client must not inherit the copy's trust pool")
}

// TestVerboseBodyLimit verifies that diagnostics report size, never payloads.
// Keep this sequential because the check temporarily captures process stderr.
func TestVerboseBodyLimit(t *testing.T) {
	value := strings.Repeat("a", 4096) + "end"
	body := `{"message":"` + value + `"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	log := &diagnosticLog{}
	c, err := goyla.NewClient(t.Context(), log, true, srv.URL)
	require.NoError(t, err)

	capture, err := os.CreateTemp(t.TempDir(), "verbose-*")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, capture.Close()) })
	original := os.Stderr
	defer func() { os.Stderr = original }()
	os.Stderr = capture
	resp, status, err := c.Get("/")
	os.Stderr = original
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, value, resp.GetMessage())

	_, err = capture.Seek(0, io.SeekStart)
	require.NoError(t, err)
	output, err := io.ReadAll(capture)
	require.NoError(t, err)
	assert.Zero(t, len(output), "verbose output must not write response bytes to stderr")
	messages := strings.Join(log.lines, " ")
	assert.Contains(t, messages, "bytes=")
	assert.NotContains(t, messages, "aaaaaaaa")
}

// TestFailedDialStats ensures direct and proxy dial failures never count as open connections.
func TestFailedDialStats(t *testing.T) {
	// The address belonged to this test, and the listener is now closed.
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	proxy, err := url.Parse(srv.URL)
	require.NoError(t, err)
	stats := &goyla.ConnStats{}
	base, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, goyla.Options{
		DialTimeout: time.Second,
		Stats:       stats,
	})
	require.NoError(t, err)

	for _, c := range []goyla.Client{base, base.Copy().WithProxy(proxy)} {
		got, status, err := c.Get("/")
		assert.Error(t, err)
		assert.Nil(t, got)
		assert.Equal(t, -1, status)
		assert.Zero(t, stats.Opened())
		assert.Zero(t, stats.Closed())
	}
}
