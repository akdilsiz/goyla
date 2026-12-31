package test

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	acceptHeader  = "Accept"
	contentHeader = "Content-Type"
	jsonType      = "application/json"
	xmlType       = "application/xml"
	jsonlType     = "application/x-ndjson"
	binaryType    = "application/octet-stream"
)

type book struct {
	XMLName xml.Name `xml:"book" json:"-"`
	ID      int      `xml:"id,attr" json:"id"`
	Title   string   `xml:"title" json:"title"`
}

// TestIndependentFormats checks different encoders and decoders across copies.
func TestIndependentFormats(t *testing.T) {
	const raw = `<book id="5"><title>Alphan</title></book>`
	const object = `{"id":5,"title":"Alphan"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		switch r.URL.Path {
		case "/json":
			assert.Equal(t, xmlType, r.Header.Get(contentHeader))
			assert.Equal(t, jsonType, r.Header.Get(acceptHeader))
			assert.Equal(t, raw, string(body))
			w.Header().Set(contentHeader, "application/vnd.api+json")
			_, _ = io.WriteString(w, object)
		case "/xml":
			assert.Equal(t, jsonType, r.Header.Get(contentHeader))
			assert.Equal(t, xmlType, r.Header.Get(acceptHeader))
			assert.JSONEq(t, object, string(body))
			w.Header().Set(contentHeader, "application/atom+xml; charset=utf-8")
			_, _ = io.WriteString(w, `<?xml version="1.0"?>`+raw)
		case "/both":
			assert.Equal(t, xmlType, r.Header.Get(contentHeader))
			assert.Equal(t, xmlType, r.Header.Get(acceptHeader))
			assert.Equal(t, raw, string(body))
			w.Header().Set(contentHeader, "text/xml")
			_, _ = io.WriteString(w, raw)
		default:
			assert.Empty(t, r.Header.Get(acceptHeader))
			_, _ = io.WriteString(w, object)
		}
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClientWithResponse[book](t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		RequestFormat: http_client.FormatJSON, ResponseFormat: http_client.FormatXML,
	})
	require.NoError(t, err)
	input := book{ID: 5, Title: "Alphan"}
	want := book{XMLName: xml.Name{Local: "book"}, ID: 5, Title: "Alphan"}
	both, err := http_client.WithFormat(base, http_client.FormatXML)
	require.NoError(t, err)
	got, status, err := both.Copy().Put("/both", input)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, &want, got)

	asJSON, err := http_client.WithResponseFormat(both, http_client.FormatJSON)
	require.NoError(t, err)
	got, _, err = asJSON.Patch("/json", input)
	require.NoError(t, err)
	assert.Equal(t, &input, got)
	got, _, err = base.Copy().Post("/xml", input)
	require.NoError(t, err)
	assert.Equal(t, &want, got)

	reset, err := http_client.WithFormat(base, http_client.FormatDefault)
	require.NoError(t, err)
	got, _, err = reset.Get("/default")
	require.NoError(t, err)
	assert.Equal(t, &input, got)
	_, _, err = reset.Post("/default", input)
	assert.Error(t, err)
}

// TestFormatValidation rejects invalid selections before making an HTTP request.
func TestFormatValidation(t *testing.T) {
	for _, opts := range []http_client.Options{
		{RequestFormat: 255}, {ResponseFormat: 255}, {MaxResponseBytes: -1}, {MaxJSONLLineBytes: -1},
		{ResponseFormat: http_client.FormatXML}, {ResponseFormat: http_client.FormatBinary}, {ResponseFormat: http_client.FormatJSONL},
	} {
		c, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, "http://127.0.0.1", opts)
		assert.Error(t, err)
		assert.Nil(t, c)
	}
	_, err := http_client.WithFormat[book](nil, http_client.FormatXML)
	assert.Error(t, err)
	base, err := http_client.NewClient(t.Context(), testLogger{}, false, "http://127.0.0.1")
	require.NoError(t, err)
	_, err = http_client.WithResponseFormat(base, http_client.FormatXML)
	assert.Error(t, err)
}

// TestXMLFailures checks strict parsing and prevents silent fallback to JSON.
func TestXMLFailures(t *testing.T) {
	for _, tc := range []struct{ name, media, body string }{
		{"malformed", xmlType, `<book></bad>`}, {"two roots", xmlType, `<book/><book/>`},
		{"wrong root", xmlType, `<other/>`}, {"trailing data", xmlType, `<book/>bad`},
		{"directive", xmlType, `<!DOCTYPE book><book/>`}, {"empty document", xmlType, "  "},
		{"wrong type", jsonType, `<book/>`}, {"broken type", "application/xml; broken", `<book/>`},
		{"wrong body", xmlType, `{"id":1}`}, {"missing end", xmlType, `<book>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(contentHeader, tc.media)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)
			c, err := http_client.NewClientWithResponse[book](t.Context(), testLogger{}, false, srv.URL, http_client.Options{ResponseFormat: http_client.FormatXML})
			require.NoError(t, err)
			got, status, err := c.Get("/")
			assert.Error(t, err)
			assert.Equal(t, -1, status)
			assert.Nil(t, got)
		})
	}
}

// TestBinaryAndResponseLimits verifies ownership after reuse and limits for both wire framings.
func TestBinaryAndResponseLimits(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read before flushing: HTTP/1 servers can discard an unread request body.
		payload, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		w.Header().Set(contentHeader, binaryType)
		if r.URL.Path == "/chunked" {
			assert.Equal(t, []byte{1, 2, 3, 4}, payload)
			assert.NoError(t, http.NewResponseController(w).Flush())
		}
		_, _ = w.Write(payload)
	}))
	t.Cleanup(srv.Close)
	c, err := http_client.NewClientWithResponse[[]byte](t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		RequestFormat: http_client.FormatBinary, ResponseFormat: http_client.FormatBinary, MaxResponseBytes: 3,
	})
	require.NoError(t, err)
	first, _, err := c.Post("/", []byte{0, 255, 2})
	require.NoError(t, err)
	for _, path := range []string{"/", "/chunked"} {
		got, status, err := c.Post(path, []byte{1, 2, 3, 4})
		require.Error(t, err, "expected limit on %s", path)
		assert.Nil(t, got)
		assert.Equal(t, -1, status)
	}
	second, _, err := c.Post("/", []byte{4})
	require.NoError(t, err)
	assert.Equal(t, &[]byte{4}, second)
	assert.Equal(t, &[]byte{0, 255, 2}, first)
}

// TestBufferedJSONL checks CRLF, an unterminated last line and per-record diagnostics.
func TestBufferedJSONL(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assert.Equal(t, jsonlType, r.Header.Get(acceptHeader))
		w.Header().Set(contentHeader, "application/jsonl; charset=utf-8")
		switch r.URL.Path {
		case "/bad":
			_, _ = io.WriteString(w, "{}\n{\n")
		case "/blank":
			_, _ = io.WriteString(w, "{}\n\n")
		case "/utf8":
			_, _ = w.Write([]byte("{}\n\"\xff\"\n"))
		case "/large":
			_, _ = io.WriteString(w, strings.Repeat(" ", 65)+"{}")
		case "/echo":
			assert.Equal(t, jsonlType, r.Header.Get(contentHeader))
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, "{\"id\":1,\"name\":\"Alphan\"}\n{\"id\":2,\"name\":\"Bilge\"}\n", string(body))
			_, _ = w.Write(body)
		default:
			_, _ = io.WriteString(w, "{\"id\":1,\"name\":\"Alphan\"}\r\n{\"id\":2,\"name\":\"Bilge\"}")
		}
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClientWithResponse[[]user](t.Context(), testLogger{}, false, srv.URL, http_client.Options{ResponseFormat: http_client.FormatJSONL, MaxJSONLLineBytes: 64})
	require.NoError(t, err)
	want := []user{{ID: 1, Name: "Alphan"}, {ID: 2, Name: "Bilge"}}
	got, _, err := base.Get("/")
	require.NoError(t, err)
	assert.Equal(t, &want, got)
	c, err := http_client.WithRequestFormat(base, http_client.FormatJSONL)
	require.NoError(t, err)
	got, _, err = c.Post("/echo", want)
	require.NoError(t, err)
	assert.Equal(t, &want, got)
	for _, bad := range []any{user{}, []chan int{make(chan int)}, []string{strings.Repeat("a", 65)}} {
		_, _, err = c.Post("/echo", bad)
		assert.Error(t, err)
	}
	assert.Equal(t, int32(2), calls.Load())
	for _, path := range []string{"/bad", "/blank", "/utf8", "/large"} {
		got, _, err = c.Get(path)
		require.Error(t, err)
		assert.Nil(t, got)
		if path == "/large" {
			assert.ErrorContains(t, err, "line 1")
		} else {
			assert.ErrorContains(t, err, "line 2")
		}
		if path == "/bad" {
			var syntax *json.SyntaxError
			assert.True(t, errors.As(err, &syntax))
		}
	}
}

// TestFormatHeaderIsolation preserves manual headers in the opposite direction.
func TestFormatHeaderIsolation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "application/example+json", r.Header.Get(acceptHeader))
		assert.Equal(t, xmlType, r.Header.Get(contentHeader))
		w.Header().Set(contentHeader, jsonType)
		_, _ = io.WriteString(w, `{"success":true}`)
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{ResponseFormat: http_client.FormatJSON})
	require.NoError(t, err)
	base.AddRequestHeader(acceptHeader, "application/example+json")
	c, err := http_client.WithRequestFormat(base, http_client.FormatXML)
	require.NoError(t, err)
	resp, _, err := c.Post("/", book{ID: 9})
	require.NoError(t, err)
	assert.True(t, resp.GetSuccess())
}

type captureLogger struct {
	testLogger
	messages []string
}

// Error records only synthetic test events for assertions.
func (l *captureLogger) Error(_, _ string, args ...any) {
	l.messages = append(l.messages, fmt.Sprint(args...))
}

// TestDecodeLogPrivacy verifies that neither raw bodies nor parser errors leak payloads.
func TestDecodeLogPrivacy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/xml" {
			w.Header().Set(contentHeader, xmlType)
			_, _ = io.WriteString(w, `<book id="private-marker"/>`)
			return
		}
		_, _ = io.WriteString(w, `{"private-marker":`)
	}))
	t.Cleanup(srv.Close)
	logger := &captureLogger{}
	c, err := http_client.NewClient(t.Context(), logger, false, srv.URL)
	require.NoError(t, err)
	_, _, err = c.Get("/json")
	require.Error(t, err)
	x, err := http_client.NewClientWithResponse[book](t.Context(), logger, false, srv.URL, http_client.Options{ResponseFormat: http_client.FormatXML})
	require.NoError(t, err)
	_, _, err = x.Get("/xml")
	require.Error(t, err)
	require.Len(t, logger.messages, 2)
	for _, message := range logger.messages {
		assert.NotContains(t, message, "private-marker")
	}
}

// TestRawJSONL validates pre-encoded request records without re-encoding their bytes.
func TestRawJSONL(t *testing.T) {
	const data = "1\r\n2"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, data, string(body))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	c, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{RequestFormat: http_client.FormatJSONL, MaxJSONLLineBytes: 1})
	require.NoError(t, err)
	_, status, err := c.Post("/", []byte(data))
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, status)
	for _, bad := range []string{"1\n{", "1\n22"} {
		_, _, err = c.Post("/", []byte(bad))
		assert.ErrorContains(t, err, "line 2")
	}
}
