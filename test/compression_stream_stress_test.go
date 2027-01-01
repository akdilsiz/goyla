//go:build compressionstress

package test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// TestCompressionExpansion verifies that a small HTTP entity cannot bypass
// the decoded byte limit. Each case is local, finite and run in isolation.
func TestCompressionExpansion(t *testing.T) {
	const limit = goyla.DefaultMaxResponseBytes
	data := bytes.Repeat([]byte{'A'}, limit+1)
	for _, coding := range loadCodings() {
		t.Run(string(coding), func(t *testing.T) {
			exact := compressedFixture(t, coding, data[:limit])
			over := compressedFixture(t, coding, data)
			require.Less(t, len(over), limit/100)
			t.Logf("wire=%d decoded=%d limit=%d", len(over), len(data), limit)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(contentHeader, binaryType)
				w.Header().Set(fasthttp.HeaderContentEncoding, string(coding))
				switch r.URL.Path {
				case "/exact":
					_, _ = w.Write(exact)
				case "/fixed":
					w.Header().Set(fasthttp.HeaderContentLength, fmt.Sprint(len(over)))
					_, _ = w.Write(over)
				case "/chunked":
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Error(err)
						return
					}
					_, _ = w.Write(over)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(srv.Close)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			client, err := goyla.NewClientWithResponse[[]byte](ctx, testLogger{}, false, srv.URL, goyla.Options{
				ResponseFormat: goyla.FormatBinary, AcceptCompression: []goyla.Compression{coding},
			})
			require.NoError(t, err)
			for _, path := range []string{"/fixed", "/chunked"} {
				got, status, err := client.Get(path)
				require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
				require.Equal(t, -1, status)
				require.True(t, got == nil, "oversized reply returned data")
			}
			// Verify the same client still works after both limits fired.
			got, status, err := client.Get("/exact")
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, status)
			require.True(t, got != nil && bytes.Equal(*got, data[:limit]), "exact-limit payload changed")
		})
	}
}

// TestCompressionLargeStream checks order and cancellation with a consumer
// deliberately held at its first callback while the server sends another row.
func TestCompressionLargeStream(t *testing.T) {
	const records = 100_000
	for _, coding := range loadCodings() {
		for _, mode := range []string{"complete", "cancel", "truncated", "limit"} {
			t.Run(string(coding)+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				started := make(chan struct{})
				second := make(chan struct{})
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set(contentHeader, jsonlType)
					w.Header().Set(fasthttp.HeaderContentEncoding, string(coding))
					zw, err := newFixtureWriter(w, coding)
					if err != nil {
						t.Error(err)
						return
					}
					defer func() { _ = zw.Close() }() // A stopped consumer may close its connection first.
					for id := range records {
						if _, err := fmt.Fprintf(zw, "{\"id\":%d,\"name\":\"Bilge\"}\n", id); err != nil {
							return
						}
						if id < 2 || id%1024 == 0 {
							if err := zw.Flush(); err != nil {
								return
							}
							if err := http.NewResponseController(w).Flush(); err != nil {
								return
							}
						}
						switch id {
						case 0:
							select {
							case <-started:
							case <-ctx.Done():
								return
							case <-r.Context().Done():
								return
							}
						case 1:
							close(second)
						}
					}
					if mode == "truncated" {
						// End the encoded stream cleanly but interrupt the last JSON record.
						_, _ = io.WriteString(zw, `{"id":`)
					}
				}))
				t.Cleanup(srv.Close)
				stats := &goyla.ConnStats{}
				limit := 8 << 20
				if mode == "limit" {
					limit = 1 << 20
				}
				client, err := goyla.NewClientWithOptions(ctx, testLogger{}, false, srv.URL, goyla.Options{
					AcceptCompression: []goyla.Compression{coding}, MaxResponseBytes: limit,
					MaxJSONLLineBytes: 128, Stats: stats, ReadTimeout: time.Minute,
				})
				require.NoError(t, err)
				seen := 0
				err = goyla.StreamJSONL(ctx, client, "/", func(row user) error {
					if row.ID != seen || row.Name != "Bilge" {
						return errors.New("record changed or arrived out of order")
					}
					seen++
					if seen == 1 {
						close(started)
						select {
						case <-second:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					if mode == "cancel" && seen == 4096 {
						cancel()
					}
					return nil
				})
				switch mode {
				case "complete":
					require.NoError(t, err)
					require.Equal(t, records, seen)
				case "cancel":
					require.ErrorIs(t, err, context.Canceled)
					require.Equal(t, 4096, seen)
				case "truncated":
					require.Error(t, err)
					require.NoError(t, ctx.Err())
					require.Equal(t, records, seen)
				case "limit":
					require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
					require.Positive(t, seen)
					require.Less(t, seen, records)
				}
				require.Equal(t, int64(1), stats.Opened())
				require.Equal(t, stats.Opened(), stats.Closed())
			})
		}
	}
}
