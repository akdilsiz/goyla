# Goyla

[![CircleCI](https://circleci.com/gh/akdilsiz/goyla/tree/main.svg?style=shield)](https://circleci.com/gh/akdilsiz/goyla/?branch=main)
[![Coverage Status](https://coveralls.io/repos/github/akdilsiz/goyla/badge.svg?branch=main)](https://coveralls.io/github/akdilsiz/goyla?branch=main)
[![Go Reference](https://pkg.go.dev/badge/github.com/akdilsiz/goyla.svg)](https://pkg.go.dev/github.com/akdilsiz/goyla)
[![Go 1.27.1 or later](https://img.shields.io/badge/Go-1.27.1%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![License: Unlicense](https://img.shields.io/badge/license-Unlicense-blue)](LICENSE)

[Requests and responses](docs/requests.md) ·
[Formats and streaming](docs/formats.md) ·
[Transport and TLS](docs/transport.md)

Goyla is an HTTP client for Go built on
[fasthttp](https://github.com/valyala/fasthttp).
Decode the `data` field of a JSON response or model the entire response with
Go generics. You can also send and receive XML, JSON Lines and binary data,
or process JSON Lines one record at a time.

## Install

Use the command below once v0.5.0 is published. For v0.4.1 or earlier, see
[Upgrading to Goyla](#upgrading-to-goyla) before changing your imports.

Requires **Go 1.27.1 or later**. Set `APP_DIR` to the directory containing your
application's `go.mod`.

```sh
cd "${APP_DIR:?Set APP_DIR to your Go module directory}" &&
  test -f go.mod && go get github.com/akdilsiz/goyla@v0.5.0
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

## Upgrading to Goyla

Starting with v0.5.0, the module path is `github.com/akdilsiz/goyla` and the
package name is `goyla`. Applications staying on v0.4.1 can keep their
existing dependency and imports.

1. Replace `github.com/akdilsiz/go-http-client` with
   `github.com/akdilsiz/goyla` in your imports. Use `goyla.NewClient` instead
   of `http_client.NewClient`, or keep the old selector with an import alias:

   ```go
   import http_client "github.com/akdilsiz/goyla"
   ```

2. Update all packages that exchange Goyla types together. An alias changes
   the local name, not type identity: `Response` and `Options` from the old
   module are distinct from those in the new module.
3. Use the [install command](#install) for the new module, tidy your
   application's dependencies and run its tests. Check any local `replace`
   directives that still refer to the old module.

The `Client` and `User-Agent` headers and the `WithIN` logger scope keep the
`go-http-client` name for compatibility. The version changes to `0.5.0`.

## Health checks and proxies

- `client.Ping(nil)` sends HTTP HEAD to the base URL, including its path.
  `client.Ping("/health")` appends `/health`. Check the returned status and
  error; the client does not retry HEAD as GET.
- Configure an HTTP, HTTPS, SOCKS5 or SOCKS5H proxy with `Options.Proxy` or
  `WithProxyOptions`. Environment-based proxy selection is opt-in.

If you are upgrading from before v0.4.0, add `Ping(path any) (*T, int, error)`
to custom `TypedClient[T]` implementations and mocks. Use named fields in
`Options` literals.

## Guides

| Task | Guide |
| --- | --- |
| Send JSON or bytes, add headers, interpret errors and empty bodies | [Requests and responses](docs/requests.md) |
| Set deadlines, tune the pool, use a proxy or pin a certificate | [Transport and TLS](docs/transport.md) |
| Choose a format or charset, limit response size or stream records | [Formats and streaming](docs/formats.md) |

## Logging

Verbose mode reports the method, status and buffered response size through
`Logger.Info`. It does not print response bodies to standard error. Filter
returned errors before logging them: they can contain sensitive details.
See [transport diagnostics](docs/transport.md#logger-and-verbose-output).

## License

[The Unlicense](LICENSE)
