# Contributing to Goyla

Thanks for helping improve Goyla. If a bug could expose data, bypass a security
check or disrupt a service, [report it privately](SECURITY.md). Do not open a
public issue or pull request for a suspected vulnerability.

## Before you start

- For a bug, search [existing issues](https://github.com/akdilsiz/goyla/issues)
  first. Include the Goyla version, Go version, operating system, expected
  behavior and actual result. A small `httptest` example is ideal.
- For a new API, dependency or change to a default, describe the use case and
  compatibility impact in an issue before implementing it.
- Start a focused branch from `development`. Keep unrelated formatting and
  refactoring out of the change.

## Develop locally

Use Go 1.27.1 or later. The repository contains two Go modules:

| Module | What belongs here |
| --- | --- |
| Root | The `goyla` package, runnable Go examples and tests of private logic |
| `test/` | Public API regressions, local HTTP/TLS servers and benchmarks |

The [test module](test/go.mod) points to the local checkout. Running
`go test ./...` at the root alone does **not** run the public API suite.

For a bug fix, add a regression test that fails before the fix and passes
with it. Use synthetic data and loopback servers, not external APIs or real
credentials. For example, when testing a rejected request, verify that the
server received no request as well as checking the returned error.

## Check your change

Run this Bash block from anywhere inside your Goyla checkout. The race detector
requires a supported platform and a working C toolchain.

```bash
(
  set -eu
  root=$(git rev-parse --show-toplevel)
  cd "$root" || exit 1
  grep -Fxq 'module github.com/akdilsiz/goyla' go.mod
  grep -Fxq 'module github.com/akdilsiz/goyla/test' test/go.mod
  export GOWORK=off
  gofmt -l .
  for module in . test; do
    (
      cd "$module" || exit 1
      go mod tidy -diff
      go mod verify
      go build -mod=readonly ./...
      go vet -mod=readonly ./...
      go test -mod=readonly -count=1 ./...
      go test -mod=readonly -race -shuffle=on -count=1 ./...
    )
  done
)
```

`gofmt -l .` should print nothing. Format any files you changed before
submitting. [CircleCI](.circleci/config.yml) also checks required tests,
benchmark smoke cases and a minimum of 95% library statement coverage measured
from `test/`. You do not need a Coveralls token to contribute.

## Open a pull request

Target **`development`**, not `main`. Include:

- The problem, the proposed change and a link to any related issue.
- What callers will observe before and after the change. Note any required
  migration, especially for headers, timeouts, TLS, proxies or response types.
- The tests you ran, their results and anything you could not verify. Include
  comparable benchmark results for performance claims.

Update Go documentation and the relevant [usage guide](README.md#guides) for
user-visible changes. Keep examples runnable and free of private data.
