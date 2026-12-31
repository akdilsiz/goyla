# go-http-client

[Requests and responses](docs/requests.md) ·
[Transport and TLS](docs/transport.md) · [Go reference](https://pkg.go.dev/github.com/akdilsiz/go-http-client)

A Go client for APIs that return JSON objects with fields such as `success`,
`message` and `data`. It uses [fasthttp](https://github.com/valyala/fasthttp)
to reuse connections. Set headers on a request copy and decode `data` directly
into a Go struct.

## Install

Requires **Go 1.27.1 or later**. Set `APP_DIR` to the directory containing your
application's `go.mod`.

```sh
cd "${APP_DIR:?Set APP_DIR to your Go module directory}" &&
  test -f go.mod && go get github.com/akdilsiz/go-http-client@v0.1.0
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
		fmt.Fprint(w, `{"success":true,"data":{"name":"Ada"}}`)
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
	fmt.Println(user.Name) // Ada
}
```

`WithCustomResponse` targets the **`data` field**, not the entire response.
Call it on a fresh `Copy()` with a non-nil pointer. Copies share the connection
pool but have independent headers. The third constructor argument disables
verbose output when set to `false`.

## Guides

| Task | Guide |
| --- | --- |
| Send JSON or bytes, add headers, interpret errors and empty bodies | [Requests and responses](docs/requests.md) |
| Set deadlines, tune the pool, use a proxy or pin a certificate | [Transport and TLS](docs/transport.md) |

**Logging:** even with verbose output disabled, the logger can receive full
URLs and malformed response bodies. Filter sensitive values before recording
any events.

## License

[The Unlicense](LICENSE)
