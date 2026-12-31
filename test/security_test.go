package test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// diagnosticLog records synthetic events from all levels without printing them.
type diagnosticLog struct {
	lines []string
}

// Info captures successful requests and verbose diagnostics.
func (l *diagnosticLog) Info(service, method string, args ...any) {
	l.lines = append(l.lines, service+" "+method+" "+fmt.Sprint(args...))
}

// Error captures transport, certificate and status errors.
func (l *diagnosticLog) Error(service, method string, args ...any) {
	l.lines = append(l.lines, service+" "+method+" "+fmt.Sprint(args...))
}

// Warn captures configuration warnings.
func (l *diagnosticLog) Warn(service, method string, args ...any) {
	l.lines = append(l.lines, service+" "+method+" "+fmt.Sprint(args...))
}

// TestRequestLogPrivacy ensures URL components and caller errors stay out of logs.
func TestRequestLogPrivacy(t *testing.T) {
	const marker = "synthetic-private-value"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/denied" {
			w.WriteHeader(http.StatusUnauthorized)
		}
		_, _ = io.WriteString(w, `{"success":true}`)
	}))
	t.Cleanup(srv.Close)
	log := &diagnosticLog{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c, err := http_client.NewClient(ctx, log, false, srv.URL)
	require.NoError(t, err)
	_, status, err := c.Get("/" + marker + "?q=" + marker)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	_, status, err = c.Get("/denied?q=" + marker)
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, status)

	readErr := errors.New(marker)
	_, err = c.WithCertificateFile(iotest.ErrReader(readErr), false)
	assert.ErrorIs(t, err, readErr)
	cancel()
	for _, send := range []func(string, any) (*http_client.Response, int, error){c.Post, c.Put, c.Patch} {
		_, _, err = send("/"+marker, nil)
		assert.ErrorIs(t, err, context.Canceled)
	}
	_, _, err = c.Get("/" + marker)
	assert.ErrorIs(t, err, context.Canceled)
	require.GreaterOrEqual(t, len(log.lines), 7)
	for _, line := range log.lines {
		if strings.Contains(line, marker) || strings.Contains(line, srv.URL) {
			t.Fatal("diagnostic event contained private request or error data")
		}
	}
}

// TestResponseTargetOwnership checks that rebinding the destination cannot
// change the payload pointer of a previously returned response.
func TestResponseTargetOwnership(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/first" {
			_, _ = io.WriteString(w, `{"data":{"name":"Hakan"}}`)
			return
		}
		_, _ = io.WriteString(w, `{"data":{"name":"Bilge"}}`)
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	c := base.Copy()
	var first, second user
	one, _, err := c.WithCustomResponse(&first).Get("/first")
	require.NoError(t, err)
	two, _, err := c.WithCustomResponse(&second).Get("/second")
	require.NoError(t, err)
	assert.Same(t, &first, one.GetDataFromPointer())
	assert.Same(t, &second, two.GetDataFromPointer())
	assert.Equal(t, user{Name: "Hakan"}, first)
	assert.Equal(t, user{Name: "Bilge"}, second)
}

// TestRequestOrigin verifies port isolation against a synthetic loopback listener.
// No real credentials or external addresses participate in this test.
func TestRequestOrigin(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	c, err := http_client.NewClient(t.Context(), testLogger{}, false, u.Scheme+"://"+u.Hostname())
	require.NoError(t, err)
	const markerHeader = "X-Local-Probe"
	c.AddRequestHeader(markerHeader, "synthetic")
	path := ":" + u.Port() + "/probe"
	for _, send := range []func(string, any) (*http_client.Response, int, error){c.Post, c.Put, c.Patch} {
		result, status, err := send(path, nil)
		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Equal(t, -1, status)
	}
	for _, send := range []func(string) (*http_client.Response, int, error){c.Get, c.Delete} {
		_, _, err := send(path)
		assert.Error(t, err)
	}
	_, _, err = c.Ping(path)
	assert.Error(t, err)
	err = http_client.StreamJSONL(t.Context(), c, path, func(int) error { return nil })
	assert.Error(t, err)
	assert.Zero(t, hits.Load(), "a path must not change the configured port")

	// A legitimate suffix after a base path must keep working.
	valid, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL+"/api/")
	require.NoError(t, err)
	_, status, err := valid.Get("users?name=Bilge")
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, status)
	assert.Equal(t, int32(1), hits.Load())
}

// TestInFlightResponseTarget exercises a rebind after the server has received
// the request but before its response is decoded. No pointer is shared by writers.
func TestInFlightResponseTarget(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
			_, _ = io.WriteString(w, `{"data":{"name":"Alp"}}`)
		case <-r.Context().Done():
			return
		}
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	var first, second user
	c := base.Copy().WithCustomResponse(&first)
	done := make(chan error, 1)
	go func() {
		_, _, err := c.Get("/")
		done <- err
	}()
	select {
	case <-started:
		c.WithCustomResponse(&second)
		close(release)
	case err := <-done:
		t.Fatalf("request ended before reaching the local handler: %v", err)
	}
	require.NoError(t, <-done)
	assert.Equal(t, user{Name: "Alp"}, first)
	assert.Equal(t, user{}, second)
}
