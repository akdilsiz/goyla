package test

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/klauspost/compress/zstd"
	brotli "github.com/molecule-man/go-brrr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

type fixtureWriter interface {
	io.WriteCloser
	Flush() error
}

// newFixtureWriter uses independent standard-library peers for gzip and zlib.
func newFixtureWriter(dst io.Writer, coding goyla.Compression) (fixtureWriter, error) {
	switch coding {
	case goyla.CompressionGzip:
		return gzip.NewWriter(dst), nil
	case goyla.CompressionDeflate:
		return zlib.NewWriter(dst), nil
	case goyla.CompressionBrotli:
		return brotli.NewWriter(dst, 4)
	case goyla.CompressionZstd:
		return zstd.NewWriter(dst, zstd.WithEncoderConcurrency(1))
	default:
		return nil, errors.New("invalid fixture coding")
	}
}

// compressedFixture creates a complete HTTP entity independently of the client.
func compressedFixture(t testing.TB, coding goyla.Compression, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := newFixtureWriter(&buf, coding)
	require.NoError(t, err)
	_, err = w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// TestCompressionRoundTrip checks the actual header tokens and compressed bytes
// in both directions, including copies after mutation of the original options.
func TestCompressionRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		coding goyla.Compression
		token  string
	}{
		{goyla.CompressionGzip, "gzip"}, {goyla.CompressionDeflate, "deflate"},
		{goyla.CompressionBrotli, "br"}, {goyla.CompressionZstd, "zstd"},
	} {
		t.Run(tc.token, func(t *testing.T) {
			payload := bytes.Repeat([]byte{0, 255, 1, 2}, 1024)
			reply := compressedFixture(t, tc.coding, payload)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, tc.token, r.Header.Get(fasthttp.HeaderAcceptEncoding))
				assert.Equal(t, tc.token, r.Header.Get(fasthttp.HeaderContentEncoding))
				wire, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Less(t, len(wire), len(payload))
				assert.Equal(t, int64(len(wire)), r.ContentLength)
				var req fasthttp.Request
				req.Header.SetContentEncoding(tc.token)
				req.SetBody(wire)
				decoded, err := req.BodyUncompressedWithLimit(len(payload))
				assert.NoError(t, err)
				assert.Equal(t, payload, decoded)
				w.Header().Set(contentHeader, binaryType)
				w.Header().Set(fasthttp.HeaderContentEncoding, strings.ToUpper(tc.token))
				_, _ = w.Write(reply)
			}))
			t.Cleanup(srv.Close)
			accept := []goyla.Compression{tc.coding}
			base, err := goyla.NewClientWithResponse[[]byte](t.Context(), testLogger{}, false, srv.URL, goyla.Options{
				RequestFormat: goyla.FormatBinary, ResponseFormat: goyla.FormatBinary,
				RequestCompression: tc.coding, AcceptCompression: accept, MaxResponseBytes: len(payload),
			})
			require.NoError(t, err)
			accept[0] = "invalid"
			input := bytes.Clone(payload)
			got, status, err := base.Copy().Post("/", input)
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, payload, *got)
			assert.Equal(t, payload, input)
		})
	}
}

// TestCompressionHeaders verifies independent selection and unchanged manual headers.
func TestCompressionHeaders(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/manual" {
			assert.Equal(t, "custom", r.Header.Get(fasthttp.HeaderAcceptEncoding))
			assert.Equal(t, "custom", r.Header.Get(fasthttp.HeaderContentEncoding))
			data, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, "raw", string(data))
		} else {
			assert.Empty(t, r.Header.Get(fasthttp.HeaderContentEncoding))
			assert.Equal(t, "br, gzip", r.Header.Get(fasthttp.HeaderAcceptEncoding))
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	for _, opts := range []goyla.Options{
		{RequestCompression: "unknown"}, {AcceptCompression: []goyla.Compression{"*"}},
		{AcceptCompression: []goyla.Compression{""}}, {AcceptCompression: []goyla.Compression{"br", "br"}},
	} {
		_, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, opts)
		require.Error(t, err)
	}
	c, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, goyla.Options{
		RequestCompression: goyla.CompressionGzip, AcceptCompression: []goyla.Compression{goyla.CompressionBrotli, goyla.CompressionGzip},
	})
	require.NoError(t, err)
	for _, key := range []string{fasthttp.HeaderAcceptEncoding, fasthttp.HeaderContentEncoding} {
		_, status, err := c.Copy().AddRequestHeader(key, "gzip").Post("/", []byte("test"))
		require.Error(t, err)
		assert.Equal(t, -1, status)
	}
	require.Zero(t, calls.Load())
	_, _, err = c.Post("/", nil)
	require.NoError(t, err)
	_, _, err = c.Ping(nil)
	require.NoError(t, err)
	manual, err := goyla.NewClient(t.Context(), testLogger{}, false, srv.URL)
	require.NoError(t, err)
	manual.AddRequestHeader(fasthttp.HeaderAcceptEncoding, "custom").AddRequestHeader(fasthttp.HeaderContentEncoding, "custom")
	_, _, err = manual.Post("/manual", []byte("raw"))
	require.NoError(t, err)
	assert.Equal(t, int32(3), calls.Load())
}

// TestCompressionStream blocks the second record until the first callback runs.
func TestCompressionStream(t *testing.T) {
	for _, tc := range []struct {
		coding goyla.Compression
		mode   string
	}{
		{goyla.CompressionGzip, "complete"}, {goyla.CompressionDeflate, "complete"},
		{goyla.CompressionBrotli, "complete"}, {goyla.CompressionZstd, "complete"},
		{goyla.CompressionGzip, "callback"}, {goyla.CompressionZstd, "cancel"},
	} {
		t.Run(string(tc.coding)+"/"+tc.mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			first := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, string(tc.coding), r.Header.Get(fasthttp.HeaderAcceptEncoding))
				w.Header().Set(contentHeader, jsonlType)
				w.Header().Set(fasthttp.HeaderContentEncoding, string(tc.coding))
				zw, err := newFixtureWriter(w, tc.coding)
				if !assert.NoError(t, err) {
					return
				}
				_, _ = io.WriteString(zw, "1\n")
				assert.NoError(t, zw.Flush())
				assert.NoError(t, http.NewResponseController(w).Flush())
				select {
				case <-first:
					_, _ = io.WriteString(zw, "2\n")
				case <-r.Context().Done():
				}
				_ = zw.Close() // Early exit may have closed the peer already.
			}))
			t.Cleanup(srv.Close)
			c, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, goyla.Options{AcceptCompression: []goyla.Compression{tc.coding}})
			require.NoError(t, err)
			stop := errors.New("stop")
			var rows []int
			err = goyla.StreamJSONL(ctx, c, "/", func(n int) error {
				rows = append(rows, n)
				if n == 1 {
					switch tc.mode {
					case "callback":
						return stop
					case "cancel":
						cancel()
					default:
						close(first)
					}
				}
				return nil
			})
			switch tc.mode {
			case "complete":
				require.NoError(t, err)
				assert.Equal(t, []int{1, 2}, rows)
			case "callback":
				require.ErrorIs(t, err, stop)
				assert.Equal(t, []int{1}, rows)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
				assert.Equal(t, []int{1}, rows)
			}
		})
	}
}

// TestCompressionFormats checks encoding order and independent request/response
// choices. The peer decodes gzip with the standard library, not Goyla's codec.
func TestCompressionFormats(t *testing.T) {
	const object = `{"id":7,"title":"Bilge"}`
	const document = `<book id="7"><title>Bilge</title></book>`
	const lines = object + "\n" + object + "\n"
	for _, tc := range []struct {
		method, media, body string
		format              goyla.Format
	}{
		{"QUERY", jsonType, object, goyla.FormatJSON},
		{"PUT", xmlType, document, goyla.FormatXML},
		{"PATCH", jsonlType, lines, goyla.FormatJSONL},
	} {
		t.Run(tc.method, func(t *testing.T) {
			reply := compressedFixture(t, goyla.CompressionDeflate, []byte(tc.body))
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, tc.media, r.Header.Get(contentHeader))
				assert.Equal(t, "gzip", r.Header.Get(fasthttp.HeaderContentEncoding))
				assert.Equal(t, "deflate", r.Header.Get(fasthttp.HeaderAcceptEncoding))
				zr, err := gzip.NewReader(r.Body)
				if !assert.NoError(t, err) {
					return
				}
				data, err := io.ReadAll(zr)
				assert.NoError(t, err)
				assert.NoError(t, zr.Close())
				assert.Equal(t, tc.body, string(data))
				w.Header().Set(contentHeader, tc.media)
				w.Header().Set(fasthttp.HeaderContentEncoding, "deflate")
				_, _ = w.Write(reply)
			}))
			t.Cleanup(srv.Close)
			opts := goyla.Options{RequestCompression: goyla.CompressionGzip,
				AcceptCompression: []goyla.Compression{goyla.CompressionDeflate},
				RequestFormat:     tc.format, ResponseFormat: tc.format}
			item := book{ID: 7, Title: "Bilge"}
			if tc.format == goyla.FormatJSONL {
				c, err := goyla.NewClientWithResponse[[]book](t.Context(), testLogger{}, false, srv.URL, opts)
				require.NoError(t, err)
				rows := []book{item, item}
				got, status, err := c.Patch("/", rows)
				require.NoError(t, err)
				assert.Equal(t, http.StatusOK, status)
				assert.Equal(t, &rows, got)
				return
			}
			c, err := goyla.NewClientWithResponse[book](t.Context(), testLogger{}, false, srv.URL, opts)
			require.NoError(t, err)
			send := c.Query
			if tc.format == goyla.FormatXML {
				send = c.Put
				item.XMLName.Local = "book"
			}
			got, status, err := send("/", item)
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, &item, got)
		})
	}
}

// TestCompressionLimits separates wire bytes from inflated bytes for replies
// with and without Content-Length. A failure must never expose a partial body.
func TestCompressionLimits(t *testing.T) {
	for _, coding := range []goyla.Compression{goyla.CompressionGzip, goyla.CompressionDeflate, goyla.CompressionBrotli, goyla.CompressionZstd} {
		plain := bytes.Repeat([]byte{42}, 4097)
		wire := compressedFixture(t, coding, plain)
		for _, tc := range []struct {
			name    string
			payload []byte
			limit   int
			chunked bool
		}{
			{"decoded", wire, len(plain) - 1, false},
			{"decoded-chunked", wire, len(plain) - 1, true},
			{"wire", compressedFixture(t, coding, []byte("x")), 1, false},
			{"wire-chunked", compressedFixture(t, coding, []byte("x")), 1, true},
		} {
			t.Run(string(coding)+"/"+tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set(contentHeader, binaryType)
					w.Header().Set(fasthttp.HeaderContentEncoding, string(coding))
					if tc.chunked {
						assert.NoError(t, http.NewResponseController(w).Flush())
					}
					_, _ = w.Write(tc.payload)
				}))
				t.Cleanup(srv.Close)
				c, err := goyla.NewClientWithResponse[[]byte](t.Context(), testLogger{}, false, srv.URL, goyla.Options{
					ResponseFormat: goyla.FormatBinary, AcceptCompression: []goyla.Compression{coding}, MaxResponseBytes: tc.limit,
				})
				require.NoError(t, err)
				got, status, err := c.Get("/")
				require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
				assert.Equal(t, -1, status)
				assert.Nil(t, got)
			})
		}
	}
}

// TestCompressionFailures rejects invalid, unsolicited and stacked codings.
func TestCompressionFailures(t *testing.T) {
	deflated := compressedFixture(t, goyla.CompressionDeflate, []byte("data"))
	for _, tc := range []struct {
		coding string
		data   []byte
	}{
		{"gzip", []byte("not gzip")}, {"deflate", []byte("invalid")},
		{"deflate", append(deflated, 1)}, {"gzip, deflate", deflated},
		{"unknown", deflated}, {"br", compressedFixture(t, goyla.CompressionBrotli, []byte("data"))},
	} {
		t.Run(tc.coding, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(contentHeader, binaryType)
				w.Header().Set(fasthttp.HeaderContentEncoding, tc.coding)
				_, _ = w.Write(tc.data)
			}))
			t.Cleanup(srv.Close)
			c, err := goyla.NewClientWithResponse[[]byte](t.Context(), testLogger{}, false, srv.URL, goyla.Options{
				ResponseFormat: goyla.FormatBinary, AcceptCompression: []goyla.Compression{goyla.CompressionGzip, goyla.CompressionDeflate},
			})
			require.NoError(t, err)
			got, status, err := c.Get("/")
			assert.Error(t, err)
			assert.Nil(t, got)
			assert.Equal(t, -1, status)
		})
	}
}

// TestCompressionOptIn checks that response decoding is independent of request
// encoding and that transport decoding precedes charset conversion.
func TestCompressionOptIn(t *testing.T) {
	plain := []byte{'"', 0xdd, 'p', 'e', 'k', '"'} // İpek in Windows-1254.
	wire := compressedFixture(t, goyla.CompressionGzip, plain)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/send" {
			assert.Empty(t, r.Header.Get(fasthttp.HeaderAcceptEncoding))
			assert.Equal(t, "deflate", r.Header.Get(fasthttp.HeaderContentEncoding))
			zr, err := zlib.NewReader(r.Body)
			if !assert.NoError(t, err) {
				return
			}
			data, err := io.ReadAll(zr)
			assert.NoError(t, err)
			assert.NoError(t, zr.Close())
			assert.Equal(t, plain, data)
		} else {
			assert.Empty(t, r.Header.Get(fasthttp.HeaderContentEncoding))
			assert.Equal(t, "gzip", r.Header.Get(fasthttp.HeaderAcceptEncoding))
		}
		w.Header().Set(fasthttp.HeaderContentEncoding, "gzip")
		if r.URL.Path == "/send" {
			w.Header().Set(contentHeader, binaryType)
		} else {
			w.Header().Set(contentHeader, "application/json; charset=windows-1254")
		}
		if r.URL.Path == "/denied" {
			w.WriteHeader(http.StatusUnauthorized)
		}
		_, _ = w.Write(wire)
	}))
	t.Cleanup(srv.Close)
	sender, err := goyla.NewClientWithResponse[[]byte](t.Context(), testLogger{}, false, srv.URL, goyla.Options{
		RequestCompression: goyla.CompressionDeflate, RequestCharset: "windows-1254",
		RequestFormat: goyla.FormatJSON, ResponseFormat: goyla.FormatBinary,
	})
	require.NoError(t, err)
	raw, _, err := sender.Post("/send", "İpek")
	require.NoError(t, err)
	assert.Equal(t, wire, *raw, "response decoding must remain opt-in")
	opts := goyla.Options{AcceptCompression: []goyla.Compression{goyla.CompressionGzip}}
	receiver, err := goyla.NewClientWithResponse[string](t.Context(), testLogger{}, false, srv.URL, opts)
	require.NoError(t, err)
	got, _, err := receiver.Get("/receive")
	require.NoError(t, err)
	assert.Equal(t, "İpek", *got)
	base, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, opts)
	require.NoError(t, err)
	resp, status, err := base.Get("/denied")
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, status)
	assert.Equal(t, "unauthorized", resp.GetMessage())
}

// TestCompressionStreamFailures never delivers a partial or oversized record.
func TestCompressionStreamFailures(t *testing.T) {
	const line = "\"Bilge\"\n"
	wire := compressedFixture(t, goyla.CompressionGzip, []byte(strings.Repeat(line, 128)))
	partial := compressedFixture(t, goyla.CompressionGzip, []byte("1\n2"))
	for _, tc := range []struct {
		name                      string
		body                      []byte
		total, maxLine, delivered int
	}{
		{"bad header", []byte("invalid"), 128, 16, 0},
		{"truncated footer", partial[:len(partial)-3], 128, 16, 1},
		{"line limit", wire, 2048, 6, 0},
		{"decoded limit", wire, 64, 7, 8},
		{"wire limit", wire, len(wire) - 1, 7, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(contentHeader, jsonlType)
				w.Header().Set(fasthttp.HeaderContentEncoding, "gzip")
				_, _ = w.Write(tc.body)
			}))
			t.Cleanup(srv.Close)
			c, err := goyla.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, goyla.Options{
				AcceptCompression: []goyla.Compression{goyla.CompressionGzip},
				MaxResponseBytes:  tc.total, MaxJSONLLineBytes: tc.maxLine,
			})
			require.NoError(t, err)
			count := 0
			err = goyla.StreamJSONL(t.Context(), c, "/", func(row any) error {
				count++
				if tc.name == "truncated footer" {
					assert.Equal(t, float64(1), row)
				} else {
					assert.Equal(t, "Bilge", row)
				}
				return nil
			})
			require.Error(t, err)
			assert.Equal(t, tc.delivered, count)
		})
	}
}
