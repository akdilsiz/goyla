# go-http-client

[Requests and responses](docs/requests.md) ·
[Formats and streaming](docs/formats.md) ·
[Transport and TLS](docs/transport.md) ·
[Go reference](https://pkg.go.dev/github.com/akdilsiz/go-http-client)

A Go HTTP client built on [fasthttp](https://github.com/valyala/fasthttp).
Decode the `data` field of a JSON response or model the entire response with
Go generics. You can also send and receive XML, JSON Lines and binary data,
or process JSON Lines one record at a time.

## Install

Requires **Go 1.27.1 or later**. Set `APP_DIR` to the directory containing your
application's `go.mod`.

```sh
cd "${APP_DIR:?Set APP_DIR to your Go module directory}" &&
  test -f go.mod && go get github.com/akdilsiz/go-http-client@v0.4.0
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

	httpclient "github.com/akdilsiz/go-http-client"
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

	client, err := httpclient.NewClient(ctx, quietLogger{}, false, server.URL)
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

## What's new in v0.4.0

- `client.Ping(nil)` sends HTTP HEAD to the base URL, including its path.
  `client.Ping("/health")` appends `/health`. Check the returned status and
  error; the client does not retry HEAD as GET.
- Configure an HTTP, HTTPS, SOCKS5 or SOCKS5H proxy with `Options.Proxy` or
  `WithProxyOptions`. Environment-based proxy selection is opt-in.

If you implement `TypedClient[T]` yourself, add `Ping(path any) (*T, int, error)`
to your implementation and mocks. Use named fields in `Options` literals.

## Guides

| Task | Guide |
| --- | --- |
| Send JSON or bytes, add headers, interpret errors and empty bodies | [Requests and responses](docs/requests.md) |
| Set deadlines, tune the pool, use a proxy or pin a certificate | [Transport and TLS](docs/transport.md) |
| Choose a format or charset, limit response size or stream records | [Formats and streaming](docs/formats.md) |

## Logging in v0.4.0

Pass `false` as the third constructor argument to disable verbose output.
For legacy buffered responses, verbose mode can write up to 4,096 bytes to
standard error, bypassing your logger. Even with verbose mode off, logger
events can contain full URLs and returned errors can include server data.
Redact sensitive values before logging. The example discards logger events.

## License

[The Unlicense](LICENSE)
