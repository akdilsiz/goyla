package test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStreamJSONL blocks the second record until the first callback runs.
func TestStreamJSONL(t *testing.T) {
	first := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, jsonlType, r.Header.Get(acceptHeader))
		assert.Equal(t, "stream", r.Header.Get("X-Test-Mode"))
		w.Header().Set(contentHeader, jsonlType)
		_, _ = io.WriteString(w, "{\"id\":1}\n")
		assert.NoError(t, http.NewResponseController(w).Flush())
		select {
		case <-first:
			_, _ = io.WriteString(w, "{\"id\":2}\n")
		case <-r.Context().Done():
			return
		}
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stats := &http_client.ConnStats{}
	base, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, true, srv.URL, http_client.Options{Stats: stats})
	require.NoError(t, err)
	c, err := base.Copy().WithCertificate(srv.Certificate().Raw, false)
	require.NoError(t, err)
	c.AddRequestHeader("X-Test-Mode", "stream")
	var got []user
	err = http_client.StreamJSONL[user](ctx, c, "/events", func(item user) error {
		got = append(got, item)
		if len(got) == 1 {
			close(first)
		}
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []user{{ID: 1}, {ID: 2}}, got)
	assert.Equal(t, int64(1), stats.Opened())
	assert.Equal(t, int64(1), stats.Closed())
}

// TestStreamCancellation verifies that cancellation wakes blocked header and body reads.
func TestStreamCancellation(t *testing.T) {
	for _, stage := range []string{"headers", "body", "client"} {
		t.Run(stage, func(t *testing.T) {
			ready := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if stage != "headers" {
					w.Header().Set(contentHeader, jsonlType)
					_, _ = io.WriteString(w, "{")
					assert.NoError(t, http.NewResponseController(w).Flush())
				}
				close(ready)
				<-r.Context().Done()
			}))
			t.Cleanup(srv.Close)
			baseCtx, stop := context.WithCancel(t.Context())
			defer stop()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			c, err := http_client.NewClient(baseCtx, testLogger{}, false, srv.URL)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() {
				done <- http_client.StreamJSONL(ctx, c, "/", func(user) error { return errors.New("unexpected item") })
			}()
			select {
			case <-ready:
				if stage == "client" {
					stop()
				} else {
					cancel()
				}
			case <-ctx.Done():
				t.Fatal("server did not receive request")
			}
			select {
			case err := <-done:
				assert.ErrorIs(t, err, context.Canceled)
			case <-time.After(2 * time.Second):
				t.Fatal("cancellation did not wake reader")
			}
		})
	}
}

// TestStreamFailures checks callback errors, HTTP failures and byte and line limits.
func TestStreamFailures(t *testing.T) {
	stop := errors.New("stop callback")
	for _, tc := range []struct {
		name, media, body          string
		status, limit, line, calls int
		want                       string
	}{
		{"status", jsonlType, "1\n", 403, 0, 0, 0, "403"},
		{"no content", jsonlType, "", 204, 0, 0, 0, ""},
		{"wrong type", jsonType, "1\n", 200, 0, 0, 0, "Content-Type"},
		{"malformed", jsonlType, "1\n{\n3\n", 200, 0, 0, 1, "line 2"},
		{"callback", jsonlType, "1\n2\n", 200, 0, 0, 1, "line 1"},
		{"total", jsonlType, "1\n2\n", 200, 3, 0, 0, ""},
		{"chunked", jsonlType, "1\n2\n", 200, 3, 0, 1, "line 2"},
		{"limit", jsonlType, "1\r\n2", 200, 4, 1, 2, ""},
		{"line", jsonlType, "1\n22\n", 200, 0, 1, 1, "line 2"},
		{"big line", jsonlType, strings.Repeat(" ", 70000) + "1\n", 200, 0, 80000, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(contentHeader, tc.media)
				w.WriteHeader(tc.status)
				if tc.name == "chunked" {
					assert.NoError(t, http.NewResponseController(w).Flush())
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)
			c, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{MaxResponseBytes: tc.limit, MaxJSONLLineBytes: tc.line})
			require.NoError(t, err)
			calls := 0
			err = http_client.StreamJSONL(t.Context(), c, "/", func(value int) error {
				calls++
				assert.Equal(t, calls, value)
				if tc.name == "callback" {
					return stop
				}
				return nil
			})
			assert.Equal(t, tc.calls, calls)
			switch {
			case tc.name == "total":
				assert.Error(t, err)
			case tc.want != "":
				assert.ErrorContains(t, err, tc.want)
			default:
				assert.NoError(t, err)
			}
			if tc.name == "callback" {
				assert.ErrorIs(t, err, stop)
			}
		})
	}
}

// TestStreamValidation covers pre-canceled contexts and nil callbacks without dispatching.
func TestStreamValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("unexpected dispatch")
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	visit := func(int) error { return errors.New("unexpected record") }
	assert.ErrorIs(t, http_client.StreamJSONL(ctx, c, "/", visit), context.Canceled)
	assert.Error(t, http_client.StreamJSONL[int](t.Context(), c, "/", nil))
	stopped, err := http_client.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	assert.ErrorIs(t, http_client.StreamJSONL(t.Context(), stopped, "/", visit), context.Canceled)
}

// TestStreamProxy ensures stream setup honors the configured CONNECT dialer.
func TestStreamProxy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(contentHeader, "application/ndjson")
		_, _ = io.WriteString(w, "1\n2\n")
	}))
	t.Cleanup(srv.Close)
	proxy, tunnels := startConnectProxy(t)
	base, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var got []int
	err = http_client.StreamJSONL(ctx, base.Copy().WithProxy(proxy), "/", func(n int) error {
		got = append(got, n)
		cancel()
		return nil
	})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []int{1}, got)
	assert.Equal(t, int32(1), tunnels.Load())
}

// TestTruncatedReplies rejects partial final records after an unexpected EOF.
func TestTruncatedReplies(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		const lengthHeader = "Content-Length"
		w.Header().Set(lengthHeader, "12")
		w.Header().Set(contentHeader, jsonlType)
		_, _ = io.WriteString(w, "1\n2")
	}))
	t.Cleanup(srv.Close)
	c, err := http_client.NewClientWithResponse[[]int](t.Context(), testLogger{}, false, srv.URL, http_client.Options{ResponseFormat: http_client.FormatJSONL})
	require.NoError(t, err)
	got, status, err := c.Get("/")
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Nil(t, got)
	assert.Equal(t, -1, status)
	var items []int
	err = http_client.StreamJSONL(t.Context(), c, "/", func(n int) error {
		items = append(items, n)
		return nil
	})
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Equal(t, []int{1}, items)
}
