# Goyla

[![CircleCI](https://circleci.com/gh/akdilsiz/goyla/tree/main.svg?style=shield)](https://circleci.com/gh/akdilsiz/goyla/?branch=main)
[![Coverage Status](https://coveralls.io/repos/github/akdilsiz/goyla/badge.svg?branch=main)](https://coveralls.io/github/akdilsiz/goyla?branch=main)
[![Go Reference](https://pkg.go.dev/badge/github.com/akdilsiz/goyla.svg)](https://pkg.go.dev/github.com/akdilsiz/goyla)
[![Go 1.27.1 or later](https://img.shields.io/badge/Go-1.27.1%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![License: Unlicense](https://img.shields.io/badge/license-Unlicense-blue)](LICENSE)

[Requests and responses](docs/requests.md) ·
[Formats and streaming](docs/formats.md) ·
[Transport and TLS](docs/transport.md) ·
[WebSockets](docs/websocket.md) · [Benchmarks](#benchmarks)

Goyla is a Go HTTP client built on [fasthttp](https://github.com/valyala/fasthttp).
Decode just the `data` field of a JSON response or model the entire response
with Go generics. Send and receive XML, JSON Lines and binary data, or stream
JSON Lines one record at a time.

Goyla v0.6.0 introduced [WebSocket sessions](#websocket-sessions) and
[HTTP QUERY](#http-query). In v0.7.0, you can configure
[WebSocket queue limits](docs/websocket.md#queue-limits) for both directions.

## Install

Requires **Go 1.27.1 or later**. Run this from your Go module directory:

```sh
go get github.com/akdilsiz/goyla@v0.8.0
```

## Make a request

This complete example starts a local server. No API account or credentials are
needed. Save it as `main.go` in a separate example module with the dependency
above installed.

```go
package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/akdilsiz/goyla"
)

// quietLogger discards events without printing URLs or response bodies.
type quietLogger struct{}

func (quietLogger) Info(string, string, ...any)  {}
func (quietLogger) Warn(string, string, ...any)  {}
func (quietLogger) Error(string, string, ...any) {}

func main() {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/users/42" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"success":true,"data":{"name":"Bilge"}}`)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := goyla.NewClient(ctx, quietLogger{}, false, server.URL)
	if err != nil {
		panic(err)
	}

	var user struct {
		Name string `json:"name"`
	}
	resp, status, err := client.Copy().WithCustomResponse(&user).Get("/users/42")
	if err != nil {
		panic(err)
	}
	if status != http.StatusOK || !resp.GetSuccess() {
		fmt.Println("Request failed:", status)
		return
	}
	fmt.Println(user.Name) // Bilge
}
```

`WithCustomResponse` targets the **`data` field**, not the entire response.
Use a fresh `Copy()` and a separate non-nil destination pointer for each
concurrent request. Copies share the connection pool but have independent
headers. For a bare object, an array or a different response envelope, use
`NewClientWithResponse[T]` to decode the entire body into `T`.

## WebSocket sessions

Use `goyla.DialWebSocket(ctx, client, "/events", opts)` with a client created
by Goyla. An HTTPS base URL opens WSS; HTTP opens WS. The session uses the
client's proxy route, TLS settings and certificate pins. Cancel either context
or call `Close` to stop the session.

Choose text, binary, JSON, JSON Lines, XML or MessagePack for each message.
For example, `WriteJSON` sends one JSON value and `ReadJSON` decodes a whole
message, not the `data` field of an HTTP response. See the
[JSON echo example](docs/websocket.md#exchange-a-message).

Use one reader and drain messages promptly. Writes are serialized. To absorb
short bursts, set these named fields in `goyla.WebSocketOptions`:

| Field | Zero value | What it limits |
| --- | --- | --- |
| `IncomingQueueSize` | 1 message | Complete messages waiting to be read |
| `OutgoingQueueSize` | Direct handoff, no buffer | Writes waiting for the writer, in admission order |
| `MaxQueuedBytes` | The larger of 32 MiB and the message limit | Queued payload bytes shared by both directions |

Each queue size accepts 0 through 65,536. The byte budget must be nonnegative.
Each message must fit both the byte budget and `Options.MaxResponseBytes`
(16 MiB by default). The budget is not a total memory limit: it excludes
in-flight I/O and payloads waiting for admission.

`Options.WriteTimeout` covers admission and pickup together. A write that
expires before pickup is discarded. Once the writer takes it, the caller
waits for the socket write result, which has its own timeout. Success is not
an acknowledgement from the peer.

`AutoReconnect` is off by default. Enabling it retries transient disconnects,
not the initial dial. Pending writes can proceed after recovery. Goyla does
not replay writes that have started or restore subscriptions. See
[reconnection and delivery](docs/websocket.md#reconnection-and-delivery).

## HTTP QUERY

Use `client.Query(path, body)` for a read-only request with a body when the
server supports `QUERY`. Set a valid `Content-Type` for the query language.
For JSON, see the [typed query example](docs/requests.md#send-an-http-query).
Goyla does not substitute GET or POST.

## Health checks and proxies

- `client.Ping(nil)` sends HTTP HEAD to the base URL, including its path.
  `client.Ping("/health")` appends `/health`. Check the returned status and
  error; the client does not retry HEAD as GET.
- Configure an HTTP, HTTPS, SOCKS5 or SOCKS5H proxy with `Options.Proxy` or
  `WithProxyOptions`. Environment-based proxy selection is opt-in.

Use named fields in `Options` literals.

## Guides

| Task | Guide |
| --- | --- |
| Send JSON or bytes, add headers, interpret errors and empty bodies | [Requests and responses](docs/requests.md) |
| Send a read-only query with a body | [HTTP QUERY](docs/requests.md#send-an-http-query) |
| Exchange messages, configure queues and handle disconnects | [WebSockets](docs/websocket.md) |
| Set deadlines, tune the pool, use a proxy or pin a certificate | [Transport and TLS](docs/transport.md) |
| Choose a format or charset, limit response size or stream records | [Formats and streaming](docs/formats.md) |

## Benchmarks

These are local measurements, not latency guarantees. Each number is the
median of five runs on Linux amd64, Go 1.27.5, AMD Ryzen 7 PRO 8840HS, with
`GOMAXPROCS=4`. The client and test server ran in the same process over
loopback without TLS. Allocations include both sides, not peak memory.

### HTTP, JSON Lines and WebSockets

Selected results, 500 operations per run. The JSONL cases read the same
1,024 records. The stream uses a dedicated connection and delivers one row
at a time. The WebSocket echo reuses a connection; a write alone does not
wait for an echo.

| Operation | µs/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| HTTP HEAD (`Ping`) | 32.80 | 1,717 | 21 |
| HTTP GET, default envelope | 42.89 | 2,995 | 38 |
| HTTP GET, typed response | 39.90 | 2,578 | 28 |
| JSONL, buffered | 948.18 | 172,075 | 2,124 |
| JSONL, streaming | 783.05 | 47,380 | 1,149 |
| WebSocket text echo | 27.94 | 1,110 | 7 |
| WebSocket binary write, 1 KiB | 9.55 | 63 | 3 |

### HTTP compression

`BenchmarkHTTPCompression` sends prebuilt JSON Lines as binary data over HTTP.
The server echoes the encoded bytes. Each operation includes one client encode,
one client decode and a byte-for-byte check, but no JSON parsing. Each run uses
200 operations. Body sizes are for one direction, excluding headers.

| Coding | 16 rows (bytes) | 1,024 rows (bytes) | 1,024 rows (µs/op) | 1,024 rows (allocs/op) |
| --- | ---: | ---: | ---: | ---: |
| No compression | 390 | 26,538 | 129.48 | 72 |
| Gzip | 94 | 2,415 | 361.15 | 87 |
| Deflate | 82 | 2,403 | 386.04 | 88 |
| Brotli | 65 | 989 | 394.77 | 91 |
| Zstandard | 95 | 857 | 260.67 | 86 |

The rows have sequential IDs and repeat the same name. On this workload,
Zstandard produced the smallest large body, but the uncompressed round trip
was faster on loopback. Measure with your payloads before choosing a coding.
See [HTTP compression](docs/formats.md#http-compression) for configuration.

### Run locally

From inside a checkout containing the benchmarks, run both groups in the
[public test module](test/go.mod). Compare runs on the same machine with the
same Go version, parallelism and payloads.

```sh
root=$(git rev-parse --show-toplevel) &&
  cd "$root/test" &&
  grep -Fxq 'module github.com/akdilsiz/goyla/test' go.mod &&
  go test -run '^$' -bench '^Benchmark(Client|JSONL|WebSocket|WebSocketWrite|WebSocketQueue)$' -benchmem -benchtime=500x -count=5 . &&
  go test -run '^$' -bench '^BenchmarkHTTPCompression$' -benchmem -benchtime=200x -count=5 .
```

## Logging

Verbose mode reports the method, status and buffered response size through
`Logger.Info`. It does not print response bodies to standard error. Filter
returned errors before logging them: they can contain sensitive details.
See [transport diagnostics](docs/transport.md#logger-and-verbose-output).

## Contributing and security

See [Contributing](CONTRIBUTING.md) for bug reports and pull requests.
[Report suspected vulnerabilities privately](SECURITY.md), not in public issues.

## License

[The Unlicense](LICENSE)
