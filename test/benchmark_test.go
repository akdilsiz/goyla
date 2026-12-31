package test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/akdilsiz/go-http-client"
)

// BenchmarkClient measures a header copy without I/O and requests to one local server.
func BenchmarkClient(b *testing.B) {
	const reply = `{"success":true,"data":{"id":42,"name":"Hakan"}}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set(contentHeader, jsonType)
		_, _ = io.WriteString(w, reply)
	}))
	b.Cleanup(server.Close)

	base, err := http_client.NewClient(b.Context(), testLogger{}, false, server.URL)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			base.Copy()
		}
	})
	b.Run("Ping", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, status, err := base.Ping("/health")
			if err != nil || status != http.StatusNoContent {
				b.Fatalf("Ping: HTTP %d, error %v", status, err)
			}
		}
	})
	b.Run("GetEnvelope", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(reply)))
		for b.Loop() {
			resp, status, err := base.Get("/users/42")
			if err != nil || status != http.StatusOK || !resp.GetSuccess() {
				b.Fatalf("Get: HTTP %d, error %v", status, err)
			}
		}
	})
	b.Run("GetTyped", func(b *testing.B) {
		type envelope struct {
			Success bool `json:"success"`
			Data    user `json:"data"`
		}
		client, err := http_client.NewClientWithResponse[envelope](b.Context(), testLogger{}, false, server.URL, http_client.Options{})
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.SetBytes(int64(len(reply)))
		for b.Loop() {
			resp, status, err := client.Get("/users/42")
			if err != nil || status != http.StatusOK || !resp.Success || resp.Data.ID != 42 {
				b.Fatalf("typed Get: HTTP %d, error %v", status, err)
			}
		}
	})
}

// BenchmarkJSONL measures complete transfers, including the stream's dedicated connection.
func BenchmarkJSONL(b *testing.B) {
	const record = `{"id":7,"name":"Bilge"}` + "\n"
	for _, count := range []int{16, 1024} {
		b.Run(fmt.Sprintf("%d", count), func(b *testing.B) {
			payload := strings.Repeat(record, count)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(contentHeader, jsonlType)
				_, _ = io.WriteString(w, payload)
			}))
			b.Cleanup(server.Close)
			client, err := http_client.NewClientWithResponse[[]user](b.Context(), testLogger{}, false, server.URL,
				http_client.Options{ResponseFormat: http_client.FormatJSONL})
			if err != nil {
				b.Fatal(err)
			}

			b.Run("Buffered", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				for b.Loop() {
					rows, status, err := client.Get("/users")
					if err != nil || status != http.StatusOK || len(*rows) != count {
						b.Fatalf("buffered JSONL: HTTP %d, error %v", status, err)
					}
				}
			})
			b.Run("Stream", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				for b.Loop() {
					seen := 0
					err := http_client.StreamJSONL(b.Context(), client, "/users", func(user) error {
						seen++
						return nil
					})
					if err != nil || seen != count {
						b.Fatalf("streamed JSONL: got %d records, want %d, error %v", seen, count, err)
					}
				}
			})
		})
	}
}
