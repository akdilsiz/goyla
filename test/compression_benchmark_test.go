package test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/akdilsiz/goyla"
	"github.com/valyala/fasthttp"
)

// BenchmarkHTTPCompression measures one request encode and response decode.
// The loopback server echoes the encoded body without running another codec.
func BenchmarkHTTPCompression(b *testing.B) {
	for _, count := range []int{16, 1024} {
		var rows bytes.Buffer
		for id := range count {
			fmt.Fprintf(&rows, "{\"id\":%d,\"name\":\"Bilge\"}\n", id)
		}
		payload := rows.Bytes()
		for _, tc := range []struct {
			name   string
			coding goyla.Compression
		}{
			{"identity", ""}, {"gzip", goyla.CompressionGzip},
			{"deflate", goyla.CompressionDeflate}, {"br", goyla.CompressionBrotli},
			{"zstd", goyla.CompressionZstd},
		} {
			b.Run(fmt.Sprintf("%d/%s", count, tc.name), func(b *testing.B) {
				var wireBytes atomic.Int64
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get(fasthttp.HeaderContentEncoding) != string(tc.coding) {
						w.WriteHeader(http.StatusUnsupportedMediaType)
						return
					}
					wire, err := io.ReadAll(r.Body)
					if err != nil {
						b.Error(err)
						return
					}
					wireBytes.Store(int64(len(wire)))
					w.Header().Set(contentHeader, binaryType)
					if tc.coding != "" {
						w.Header().Set(fasthttp.HeaderContentEncoding, string(tc.coding))
					}
					if _, err := w.Write(wire); err != nil {
						b.Error(err)
					}
				}))
				b.Cleanup(srv.Close)
				opts := goyla.Options{
					RequestFormat: goyla.FormatBinary, ResponseFormat: goyla.FormatBinary,
					RequestCompression: tc.coding,
				}
				if tc.coding != "" {
					opts.AcceptCompression = []goyla.Compression{tc.coding}
				}
				c, err := goyla.NewClientWithResponse[[]byte](b.Context(), testLogger{}, false, srv.URL, opts)
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				for b.Loop() {
					got, status, err := c.Post("/echo", payload)
					if err != nil || status != http.StatusOK || got == nil || !bytes.Equal(*got, payload) {
						b.Fatalf("echo mismatch: HTTP %d, error %v", status, err)
					}
				}
				b.ReportMetric(float64(wireBytes.Load()), "wire-B/op")
			})
		}
	}
}
