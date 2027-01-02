# Working on Goyla

These instructions apply to the entire `github.com/akdilsiz/goyla` repository.
Goyla is a Go HTTP and WebSocket client. Keep the library usable from a
standalone checkout without private dependencies or local paths.

## Before making changes

1. Read [CONTRIBUTING.md](CONTRIBUTING.md) and the guide for the affected
   feature below. For suspected vulnerabilities, use [SECURITY.md](SECURITY.md).
   Keep sensitive details out of public issues, PRs and CI logs.
2. Check the branch and working tree. Preserve unrelated changes, including
   untracked files. Trace the public call through the implementation and its
   tests before choosing what to change.
3. Keep the patch focused. For a new API, dependency or default, discuss the
   use case and compatibility impact as described in the contribution guide.
   Ask before opening an issue or making an unrequested change.

## Where to work

| Area | Start here | Guide |
| --- | --- | --- |
| Constructors, options and requests | `typed.go`, `options.go`, `client.go`, `response.go` | [Requests](docs/requests.md) |
| Codecs and incremental reads | `format.go`, `charset.go`, `jsonl.go`, `stream.go` | [Formats and streaming](docs/formats.md) |
| HTTP versions, TLS and proxies | `transport.go`, `protocol.go`, `connect_udp.go`, `certificate.go`, `proxy*.go` | [Transport and TLS](docs/transport.md) |
| WebSocket sessions and reconnects | `websocket.go`, `websocket_messages.go` | [WebSockets](docs/websocket.md) |
| Write ownership and queue limits | `websocket_queue.go`, `websocket_queue_test.go` | [Writer algorithm](docs/websocket-writer.md) |

There are **two Go modules**. The [root module](go.mod) contains the library,
runnable examples and tests that need private access. Put public API tests,
loopback fixtures and benchmarks in the [test module](test/go.mod). Its local
`replace` directive points to the checkout. Keep test-only dependencies out
of the library module.

## Preserve the public contract

- Follow the surrounding Go style. Use named option fields and document
  exported APIs, zero values, ownership, cancellation and error behavior.
  Prefer an existing code path over a parallel implementation.
- Keep `Client` and `TypedClient[T]` consistent. Adding an interface method
  affects external implementations and mocks. Check callers before changing
  a signature, response shape, default, wire format or retry policy.
- `WithCustomResponse` binds only `data` on a fresh copy. Use a distinct
  destination per request. `NewClientWithResponse[T]` decodes the whole body.
  Test empty responses, non-2xx statuses and malformed data separately.
- Keep request encoding independent of response decoding. Do not silently
  guess another format or change the HTTP method. Preserve streaming: a
  callback must not need the entire response before receiving the first row.

## Protect connections and data

- Validate the origin before attaching headers. Never forward proxy credentials
  to the target or fall back to a direct connection after a proxy failure.
- Preserve the HTTP/1.1 default. For HTTP/2 and HTTP/3, verify ALPN at the
  test peer and check that canceling a stream leaves siblings usable. Never
  downgrade a forced protocol or route QUIC around a configured proxy.
  Test CONNECT-UDP with a fixed loopback destination, both H3 carriers and
  separate proxy and origin verification. Never route a TCP upgrade around it.
- Keep proxy TLS and target TLS separate. Pinning supplements certificate and
  hostname verification; it does not replace either check.
- Never log credentials, request URLs, payloads or raw transport errors.
  Do not consume a response stream to produce diagnostics. Use synthetic data
  and local servers only, never real accounts or external services in tests.
- Bound network operations and respect configured byte limits. Test the exact
  boundary and one byte over it, including bodies of unknown length.

## WebSocket concurrency and memory

- Keep one reader and one writer per active connection. Stop the old reader
  before reconnecting. Never replay a started write. Local write success is
  not a peer acknowledgement.
- FIFO order starts at admission. Keep the shared queue byte budget separate
  from in-flight I/O. Do not hold the queue lock during socket operations.
- Distinguish a timeout before pickup from a write already owned by the writer.
  After pickup, wait for the actual result before reusing any buffer. Clear
  owned bytes before pooling; do not clear caller-owned binary input.
- Give every goroutine an exit path. Prefer channels or `testing/synctest` to
  sleeps for ordering. Exercise cancellation, stalled peers and shutdown under
  the race detector.

## Verify the change

Use the Go version declared in `go.mod` or later. For CI parity, check the
pinned toolchain in [CircleCI](.circleci/config.yml). Follow the executable
[local checks](CONTRIBUTING.md#check-your-change) with `GOWORK=off`.

- For a bug fix, reproduce the failure first. Assert observable behavior: for
  example, verify that a rejected request never reached the local server.
- Format changed Go files. Check module consistency, build, vet, normal tests
  and shuffled race tests in **both modules**. A root-only test run misses
  the public API suite. Do not hide failures by skipping tests or lowering
  thresholds.
- The `test/` suite alone must cover at least **95% of library statements**.
  CI merges root and external profiles for Coveralls separately. Do not report
  combined Go coverage as the external gate or as hosted line coverage.
- For performance changes, compare the same benchmark and payload before and
  after. Report time, bytes and allocations per operation. A benchmark smoke
  test alone does not establish a speedup.

## Documentation and delivery

- Write comments, guides and examples in English. Use Turkish personal names
  such as Bilge or Alp in examples. Preserve protocol literals and encoding
  test vectors.
- Update Go documentation and the relevant guide with user-visible behavior.
  Keep examples runnable. Update Graphviz `.dot` sources and rendered `.svg`
  files together. Check relative links and inspect the rendered diagrams.
  Use `Open diagram` and `Graphviz source` for links to static files.
- Branch from `development` and target `development` for ordinary PRs, not
  `main`. Review the complete diff. Keep commits focused and use descriptive
  English titles. Get separate approval for each commit, push and PR. Leave
  merges, release tags and publication to the maintainer.
- Summarize the behavior change, affected callers, migration if needed, checks
  run and any gaps. Distinguish local results from hosted CI and releases.
