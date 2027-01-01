//go:build compressionstress

package test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akdilsiz/goyla"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// loadCodings lists the four HTTP codings used in mixed traffic.
func loadCodings() []goyla.Compression {
	return []goyla.Compression{
		goyla.CompressionGzip, goyla.CompressionDeflate,
		goyla.CompressionBrotli, goyla.CompressionZstd,
	}
}

// compressionPeer echoes only the encoded bytes. The first wave waits for all
// workers at the server, so concurrency is observed rather than inferred.
func compressionPeer(t *testing.T, ctx context.Context, workers, limit int, wire *atomic.Int64) string {
	t.Helper()
	var arrivals atomic.Int64
	ready := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		coding := r.Header.Get(fasthttp.HeaderContentEncoding)
		if coding == "" || coding != r.Header.Get(fasthttp.HeaderAcceptEncoding) {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		if r.ContentLength < 1 || r.ContentLength > int64(limit) {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		if arrivals.Add(1) == int64(workers) {
			close(ready)
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return
		case <-r.Context().Done():
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(limit)))
		if err != nil || int64(len(body)) != r.ContentLength {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		wire.Add(r.ContentLength)
		w.Header().Set(contentHeader, binaryType)
		w.Header().Set(fasthttp.HeaderContentEncoding, coding)
		if _, err := w.Write(body); err != nil && ctx.Err() == nil {
			t.Errorf("echo failed: %T", err)
		}
	}))
	srv.Config.ReadHeaderTimeout = 10 * time.Second
	srv.Config.ReadTimeout = time.Minute
	srv.Config.WriteTimeout = time.Minute
	srv.Config.IdleTimeout = time.Minute
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.URL
}

// compressionClients share one connection pool per coding, never a payload.
func compressionClients(t *testing.T, ctx context.Context, url string, limit int, codings []goyla.Compression) []goyla.TypedClient[[]byte] {
	t.Helper()
	clients := make([]goyla.TypedClient[[]byte], 0, len(codings))
	for _, coding := range codings {
		c, err := goyla.NewClientWithResponse[[]byte](ctx, testLogger{}, false, url, goyla.Options{
			RequestFormat: goyla.FormatBinary, ResponseFormat: goyla.FormatBinary,
			RequestCompression: coding, AcceptCompression: []goyla.Compression{coding},
			MaxResponseBytes: limit, ReadTimeout: time.Minute, WriteTimeout: time.Minute,
		})
		require.NoError(t, err)
		clients = append(clients, c)
	}
	return clients
}

// compressionBatch measures end-to-end calls, not just codec CPU time. Each
// worker owns a disjoint sample range and embeds a unique ID in every request.
func compressionBatch(t *testing.T, clients []goyla.TypedClient[[]byte], workers, rounds, size int, wire *atomic.Int64) {
	t.Helper()
	elapsed := make([]time.Duration, workers*rounds)
	var ready, done sync.WaitGroup
	ready.Add(workers)
	start := make(chan struct{})
	for worker := range workers {
		done.Go(func() {
			data := bytes.Repeat([]byte("01234567"), size/8)
			ready.Done()
			<-start
			for turn := range rounds {
				id := worker*rounds + turn
				binary.LittleEndian.PutUint64(data, uint64(id))
				c := clients[(worker+turn)%len(clients)]
				begin := time.Now()
				got, status, err := c.Post("/echo", data)
				elapsed[id] = time.Since(begin)
				if err != nil || status != http.StatusOK || got == nil || !bytes.Equal(*got, data) {
					t.Errorf("worker=%d turn=%d HTTP=%d error=%T or mismatched payload", worker, turn, status, err)
					return
				}
			}
		})
	}
	ready.Wait()
	before := wire.Load()
	begin := time.Now()
	close(start)
	done.Wait()
	seconds := time.Since(begin).Seconds()
	if t.Failed() {
		t.FailNow()
	}
	slices.Sort(elapsed)
	n := len(elapsed)
	plain := float64(n) * float64(size)
	encoded := wire.Load() - before
	require.Positive(t, encoded)
	if n == 1 {
		t.Logf("payload=%d wire=%d ratio=%.2fx elapsed=%v", size, encoded, plain/float64(encoded), elapsed[0])
		return
	}
	t.Logf("workers=%d bytes=%d requests=%d req/s=%.1f MiB/s=%.2f ratio=%.2fx p50=%v p95=%v p99=%v",
		workers, size, n, float64(n)/seconds, plain/(1<<20)/seconds, plain/float64(encoded),
		elapsed[(n*50-1)/100], elapsed[(n*95-1)/100], elapsed[(n*99-1)/100])
}

// TestCompressionConcurrency exercises simultaneous requests against shared
// clients. Keep these payloads small even at the highest concurrency level.
func TestCompressionConcurrency(t *testing.T) {
	for _, workers := range []int{1, 10, 50, 100, 500} {
		t.Run(fmt.Sprintf("workers-%d", workers), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			var wire atomic.Int64
			url := compressionPeer(t, ctx, workers, 1<<20, &wire)
			clients := compressionClients(t, ctx, url, 1<<20, loadCodings())
			compressionBatch(t, clients, workers, max(8, 1000/workers), 1<<10, &wire)
		})
	}
}

// TestCompressionPayloads runs large round trips serially. The payload is
// deliberately repetitive; this is a size and integrity check, not a corpus.
func TestCompressionPayloads(t *testing.T) {
	for _, coding := range loadCodings() {
		for _, size := range []int{1 << 10, 64 << 10, 1 << 20, 10 << 20, 100 << 20} {
			t.Run(fmt.Sprintf("%s/%dKiB", coding, size>>10), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
				defer cancel()
				var wire atomic.Int64
				url := compressionPeer(t, ctx, 1, size, &wire)
				clients := compressionClients(t, ctx, url, size, []goyla.Compression{coding})
				compressionBatch(t, clients, 1, 1, size, &wire)
			})
		}
	}
}

// TestCompressionSoak repeats bounded batches for three minutes. Memory and
// goroutine samples include both peers and runtime pools; track trends rather
// than treating a single GC sample as proof that there is no leak.
func TestCompressionSoak(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	const workers = 16
	var wire atomic.Int64
	url := compressionPeer(t, ctx, workers, 1<<20, &wire)
	clients := compressionClients(t, ctx, url, 1<<20, loadCodings())
	compressionBatch(t, clients, workers, 8, 64<<10, &wire)
	start := time.Now()
	var m runtime.MemStats
	var requests int
	for window := 0; window <= 6; window++ {
		until := start.Add(time.Duration(window) * 30 * time.Second)
		for time.Now().Before(until) {
			compressionBatch(t, clients, workers, 64, 64<<10, &wire)
			requests += workers * 64
		}
		runtime.GC()
		runtime.ReadMemStats(&m)
		t.Logf("window=%d requests=%d heap=%d heapObjects=%d totalAlloc=%d gc=%d goroutines=%d",
			window, requests, m.HeapAlloc, m.HeapObjects, m.TotalAlloc, m.NumGC, runtime.NumGoroutine())
	}
	require.Positive(t, requests)
	require.NoError(t, ctx.Err())
}
