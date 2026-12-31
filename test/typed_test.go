package test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type user struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

type userResponse struct {
	Result user   `json:"result"`
	Cursor string `json:"cursor"`
	Reason string `json:"reason"`
}

// TestTypedMethods checks the complete response model after fluent configuration.
func TestTypedMethods(t *testing.T) {
	const traceHeader = "X-Test-Trace"
	body := []byte(`{"name":"Hakan"}`)
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, method, r.Method)
				assert.Equal(t, "/users", r.URL.Path)
				assert.Equal(t, "typed", r.Header.Get(traceHeader))
				got, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				if method == http.MethodGet || method == http.MethodDelete {
					assert.Empty(t, got)
				} else {
					assert.Equal(t, body, got)
				}
				_, _ = io.WriteString(w, `{"result":{"id":42,"name":"Hakan"},"cursor":"next"}`)
			}))
			t.Cleanup(srv.Close)

			stats := &http_client.ConnStats{}
			base, err := http_client.NewClientWithResponse[userResponse](t.Context(), testLogger{}, false, srv.URL, http_client.Options{Stats: stats})
			require.NoError(t, err)
			c := base.Copy().JSON().AddRequestHeader(traceHeader, "typed")
			var result *userResponse
			var status int
			switch method {
			case http.MethodGet:
				result, status, err = c.Get("/users")
			case http.MethodPost:
				result, status, err = c.Post("/users", body)
			case http.MethodPut:
				result, status, err = c.Put("/users", body)
			case http.MethodPatch:
				result, status, err = c.Patch("/users", body)
			case http.MethodDelete:
				result, status, err = c.Delete("/users")
			}
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, &userResponse{Result: user{ID: 42, Name: "Hakan"}, Cursor: "next"}, result)
			assert.Equal(t, int64(1), stats.Opened())
		})
	}
}

// TestDefaultResponseTarget keeps the original Client and data-only behavior.
func TestDefaultResponseTarget(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"success":true,"data":{"id":42,"name":"Hakan"}}`)
	}))
	t.Cleanup(srv.Close)

	base, err := http_client.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	var target user
	c := base.Copy().WithCustomResponse(&target)
	resp, status, err := c.Get("/users")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.True(t, resp.GetSuccess())
	assert.Equal(t, user{ID: 42, Name: "Hakan"}, target)
}

// TestTypedStatus ensures each call gets a new model, including error responses.
func TestTypedStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /denied", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"reason":"denied"}`)
	})
	mux.HandleFunc("GET /broken", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{`)
	})
	mux.HandleFunc("DELETE /users/1", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c, err := http_client.NewClientWithResponse[userResponse](ctx, testLogger{}, false, srv.URL, http_client.Options{})
	require.NoError(t, err)

	denied, status, err := c.Get("/denied")
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, status)
	assert.Equal(t, &userResponse{Reason: "denied"}, denied)

	result, status, err := c.Delete("/users/1")
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, status)
	assert.Equal(t, &userResponse{}, result)
	assert.NotSame(t, denied, result)

	result, status, err = c.Get("/broken")
	var syntaxErr *json.SyntaxError
	assert.ErrorAs(t, err, &syntaxErr)
	assert.Equal(t, -1, status)
	assert.Nil(t, result)

	cancel()
	result, status, err = c.Get("/denied")
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, -1, status)
	assert.Nil(t, result)
}

// TestTypedArray distinguishes empty arrays from null and checks element order.
func TestTypedArray(t *testing.T) {
	for _, tc := range []struct {
		name, payload string
		want          []user
	}{
		{"list", `[{"id":7,"name":"Hakan"},{"id":9,"name":"Batuhan"}]`, []user{{ID: 7, Name: "Hakan"}, {ID: 9, Name: "Batuhan"}}},
		{"empty", `[]`, []user{}},
		{"null", `null`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, tc.payload)
			}))
			t.Cleanup(srv.Close)

			c, err := http_client.NewClientWithResponse[[]user](t.Context(), testLogger{}, false, srv.URL, http_client.Options{})
			require.NoError(t, err)
			got, status, err := c.Get("/users")
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, &tc.want, got)
		})
	}
}

// TestTypedParallelCopies checks that request-specific headers and results stay isolated.
func TestTypedParallelCopies(t *testing.T) {
	const requestHeader = "X-Request-Number"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.Header.Get(requestHeader))
		if err != nil {
			http.Error(w, "missing ID", http.StatusBadRequest)
			return
		}
		assert.NoError(t, json.NewEncoder(w).Encode(user{ID: id, Name: r.URL.Path}))
	}))
	t.Cleanup(srv.Close)

	base, err := http_client.NewClientWithResponse[user](t.Context(), testLogger{}, false, srv.URL, http_client.Options{})
	require.NoError(t, err)
	for id := 1; id <= 8; id++ {
		name := strconv.Itoa(id)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			path := "/users/" + name
			got, status, err := base.Copy().AddRequestHeader(requestHeader, name).Get(path)
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, &user{ID: id, Name: path}, got)
		})
	}
}

// TestTypedErrors checks that failed requests never expose a partially decoded model.
func TestTypedErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"name":"partial","id":"not a number"}`)
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c, err := http_client.NewClientWithResponse[user](ctx, testLogger{}, false, srv.URL, http_client.Options{})
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		send func(string, any) (*user, int, error)
	}{
		{"POST", c.Post}, {"PUT", c.Put}, {"PATCH", c.Patch},
	} {
		t.Run(tc.name+" invalid request body", func(t *testing.T) {
			got, status, err := tc.send("/users", "not bytes")
			require.Error(t, err)
			var mismatch *json.UnmarshalTypeError
			assert.NotErrorAs(t, err, &mismatch)
			assert.Nil(t, got)
			assert.Equal(t, -1, status)
		})
	}

	calls := []struct {
		name string
		send func(string) (*user, int, error)
	}{
		{"GET", c.Get}, {"DELETE", c.Delete},
		{"POST", func(path string) (*user, int, error) { return c.Post(path, nil) }},
		{"PUT", func(path string) (*user, int, error) { return c.Put(path, nil) }},
		{"PATCH", func(path string) (*user, int, error) { return c.Patch(path, nil) }},
	}
	for _, tc := range calls {
		t.Run(tc.name+" type mismatch", func(t *testing.T) {
			got, status, err := tc.send("/users")
			var mismatch *json.UnmarshalTypeError
			require.ErrorAs(t, err, &mismatch)
			assert.Equal(t, "id", mismatch.Field)
			assert.Nil(t, got)
			assert.Equal(t, -1, status)
		})
	}

	cancel()
	for _, tc := range calls {
		t.Run(tc.name+" canceled", func(t *testing.T) {
			got, status, err := tc.send("/users")
			assert.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, got)
			assert.Equal(t, -1, status)
		})
	}
}
