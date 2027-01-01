package test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestQuery verifies the RFC 10008 method, complete typed reply and request
// body on the wire. A URI query component is independent of the QUERY body.
func TestQuery(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "QUERY", r.Method)
		assert.Equal(t, "/api/users?page=2", r.URL.RequestURI())
		assert.Equal(t, "application/json", r.Header.Get(contentHeader))
		data, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, `{"name":"Bilge"}`, string(data))
		w.Header().Set(contentHeader, "application/json")
		_, _ = io.WriteString(w, `[{"name":"Bilge"}]`)
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := goyla.NewClientWithResponse[[]user](ctx, testLogger{}, false, srv.URL+"/api", goyla.Options{
		RequestFormat: goyla.FormatJSON, ResponseFormat: goyla.FormatJSON,
	})
	require.NoError(t, err)
	filter := struct {
		Name string `json:"name"`
	}{Name: "Bilge"}
	got, status, err := c.Query("/users?page=2", filter)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, &[]user{{Name: "Bilge"}}, got)
	assert.Equal(t, int32(1), hits.Load())
}

// TestQueryValidation checks that missing or conflicting media types, bad
// input, a port override and cancellation never reach the peer.
func TestQueryValidation(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	for _, media := range []string{"", "not-a-type", "*/*", "bad type"} {
		got, status, err := base.Copy().AddRequestHeader(contentHeader, media).Query("/", []byte("term"))
		assert.Error(t, err)
		assert.Nil(t, got)
		assert.Equal(t, -1, status)
	}
	forJSON, err := goyla.WithRequestFormat(base, goyla.FormatJSON)
	require.NoError(t, err)
	_, _, err = forJSON.Copy().AddRequestHeader(contentHeader, "application/xml").Query("/", true)
	assert.Error(t, err)
	_, _, err = forJSON.Query("/", make(chan string))
	assert.Error(t, err)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	other, err := goyla.NewClient(ctx, testLogger{}, false, u.Scheme+"://"+u.Hostname())
	require.NoError(t, err)
	_, _, err = other.JSON().Query(":"+u.Port()+"/", []byte("true"))
	assert.Error(t, err)
	cancel()
	_, _, err = forJSON.Query("/", true)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, hits.Load())
}

// TestQueryRawAndStatus preserves caller-defined query languages, status
// codes and the standard data binding, without rewriting QUERY as GET/POST.
func TestQueryRawAndStatus(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		assert.Equal(t, "QUERY", r.Method)
		assert.Equal(t, "application/example-query", r.Header.Get(contentHeader))
		data, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, "name=Alp", string(data))
		switch r.URL.Path {
		case "/ok":
			_, _ = io.WriteString(w, `{"success":true,"data":{"name":"Alp"}}`)
		case "/bad":
			_, _ = io.WriteString(w, `{`)
		case "/redirect":
			const locationHeader = "Location"
			w.Header().Set(locationHeader, "/ok")
			w.WriteHeader(http.StatusSeeOther)
		default:
			w.WriteHeader(http.StatusUnsupportedMediaType)
		}
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	base.AddRequestHeader(contentHeader, "application/example-query")
	var dst user
	payload := []byte("name=Alp")
	resp, status, err := base.Copy().WithCustomResponse(&dst).Query("/ok", payload)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Same(t, &dst, resp.GetDataFromPointer())
	assert.Equal(t, "Alp", dst.Name)
	_, status, err = base.Query("/unsupported", payload)
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnsupportedMediaType, status)
	_, status, err = base.Query("/redirect", payload)
	require.NoError(t, err)
	assert.Equal(t, http.StatusSeeOther, status)
	got, status, err := base.Query("/bad", payload)
	require.Error(t, err)
	assert.Nil(t, got)
	assert.Equal(t, -1, status)
	assert.Equal(t, int32(4), hits.Load())
}

// TestQueryRetry verifies that QUERY uses the existing idempotent retry policy.
func TestQueryRetry(t *testing.T) {
	addr, accepted, closed := startClosingServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClient(ctx, testLogger{}, false, addr)
	require.NoError(t, err)
	for range 2 {
		_, status, err := base.JSON().Query("/", []byte(`{}`))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		select {
		case <-closed:
		case <-ctx.Done():
			t.Fatal("peer did not close")
		}
	}
	assert.Equal(t, int32(2), accepted.Load())
}

// TestQueryTimeout verifies that retry eligibility never overrides a timeout.
func TestQueryTimeout(t *testing.T) {
	addr, hits, _ := startSlowCountingServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, addr, goyla.Options{ReadTimeout: 200 * time.Millisecond, RequestFormat: goyla.FormatJSON})
	require.NoError(t, err)
	resp, status, err := base.Query("/", true)
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, -1, status)
	assert.Equal(t, int32(1), hits.Load())
}
