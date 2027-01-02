# Request formats, response formats and JSON Lines

[Requests and responses](requests.md) · [Transport and TLS](transport.md)

Choose the request and response formats independently. For example, you can
send JSON and receive XML. Goyla uses `golang.org/x/text` for charset
conversion.

| Format | Request (`Content-Type`) | Response (`Accept` and model `T`) |
| --- | --- | --- |
| `FormatDefault` | Send `[]byte` or `nil`. An explicit request charset labels the bytes as JSON. | No `Accept` override. Decode JSON after charset conversion. |
| `FormatJSON` | `application/json`, marshal a Go value | `application/json`, any JSON-compatible model |
| `FormatXML` | `application/xml`, marshal with `encoding/xml` | `application/xml`, a custom struct |
| `FormatJSONL` | `application/x-ndjson`, encode a slice or array one element per line | `application/x-ndjson`, a slice such as `[]Event` |
| `FormatBinary` | `application/octet-stream`, raw `[]byte` | `application/octet-stream`, `[]byte` |

`nil` means no body. A `[]byte` body skips serialization and charset conversion.
HTTP compression, if enabled, still applies to these bytes.
For JSONL, raw lines are validated before dispatch. `JSON()` and `Binary()`
set headers only. To select codecs, use the `RequestFormat` and
`ResponseFormat` fields in a named `Options` literal.

## HTTP compression

Goyla introduced opt-in HTTP compression in v0.8.0. Configure each direction
independently.
For example, to send gzip and accept four response codings:

```go
opts := goyla.Options{
	RequestFormat:      goyla.FormatJSON,
	RequestCompression: goyla.CompressionGzip,
	AcceptCompression: []goyla.Compression{
		goyla.CompressionZstd,
		goyla.CompressionBrotli,
		goyla.CompressionGzip,
		goyla.CompressionDeflate,
	},
	MaxResponseBytes: 8 << 20,
}
client, err := goyla.NewClientWithOptions(ctx, logger, false, baseURL, opts)
if err != nil {
	return err
}
resp, status, err := client.Post("/users", map[string]string{"name": "Bilge"})
```

| Option value | HTTP coding |
| --- | --- |
| `CompressionGzip` | `gzip` |
| `CompressionDeflate` | `deflate` (zlib wrapper, not raw DEFLATE) |
| `CompressionBrotli` | `br` |
| `CompressionZstd` | `zstd` |

- `RequestCompression` compresses a nonempty body after serialization and
  charset conversion. It sets `Content-Encoding` once before transport retries.
  Choose a coding the endpoint supports. A rejected request is not retried
  uncompressed. Do not pre-compress bytes when using this option.
- `AcceptCompression` sets `Accept-Encoding` in list order without quality
  weights. The server selects one coding or sends plain bytes. The constructor
  rejects unknown or repeated selections and snapshots the list for copies.
  Do not also set a header managed by the selected option. With both options
  disabled, Goyla leaves manual headers and payloads alone.
- For an opted-in response, `MaxResponseBytes` limits both the encoded body
  and the decompressed bytes before charset conversion. Zero selects 16 MiB,
  including for the default JSON model. This is not a process memory limit.
  A codec may need extra working memory. Request bodies are buffered.
- A coding outside the advertised set or a comma-separated stack is an error.
  Goyla uses the `Content-Encoding` value exposed by the HTTP transport. It
  does not guess from the body. `StreamJSONL` decodes incrementally and checks
  record limits after decompression. A callback may already have processed
  rows when a later checksum or decoding error occurs.

![HTTP compression and byte limits](diagrams/http-compression.svg)

[Open diagram](diagrams/http-compression.svg) ·
[Graphviz source](diagrams/http-compression.dot) ·
[Local benchmarks](../README.md#http-compression)

## Character encodings

Prefer UTF-8 for JSON and JSONL. A single UTF-8 document can carry `中文`,
`日本語`, `한국어`, `İstanbul`, `𠀀` and `😀` together. Use other encodings
only when a peer requires them. A charset maps text to bytes; it is not HTTP
`Content-Encoding` compression.

```go
client, err := goyla.NewClientWithResponse[Book](ctx, logger, false, baseURL,
    goyla.Options{
        RequestFormat:   goyla.FormatJSON,
        RequestCharset:  "us-ascii",
        ResponseFormat:  goyla.FormatXML,
        ResponseCharset: "Shift_JIS",
    })
```

This client sends ASCII-safe JSON and reads Japanese XML. `Book` is defined
below. The two charset settings are independent of each other and the formats.
Use `WithRequestCharset(client, "windows-1254")`,
`WithResponseCharset(client, "GB18030")` or `WithCharset(client, "UTF-8")`
to get a configured copy and an error. Pass an empty string to reset the selected direction.

| Wire requirement | Example labels | Notes |
| --- | --- | --- |
| Multilingual | `UTF-8` | Default for text; no language detection or normalization. |
| ASCII-only | `US-ASCII`, `ASCII` | `中😀` becomes `\u4E2D\uD83D\uDE00` in JSON or `&#x4E2D;&#x1F600;` in XML text. |
| Chinese | `GB18030`, `GBK`, `Big5` | Prefer GB18030 for a wider repertoire. |
| Japanese | `Shift_JIS`, `EUC-JP`, `ISO-2022-JP` | Each JSONL line must decode independently. |
| Korean | `EUC-KR` | Use UTF-8 for characters outside its repertoire. |
| Turkish | `ISO-8859-9`, `Windows-1254` | `latin5` and `cp1254` are accepted aliases. |
| Western European and Cyrillic | `Windows-1252`, `Windows-1251` | Select the encoding used by the peer. |
| UTF-16 documents | `UTF-16`, `UTF-16LE`, `UTF-16BE` | JSON and XML only. UTF-16 does not preserve single-byte line delimiters. |

- Labels are case-insensitive. Unknown or unsupported labels return an error.
  A character not representable in the chosen legacy charset fails encoding
  before dispatch. ASCII escaping does not change XML names or CDATA: if the
  XML tokens would change, encoding fails.
- `RequestCharset` sets the `charset` parameter on `Content-Type`. A raw
  `[]byte` request must already use that encoding. To have the client encode
  Go values, set an explicit request format.
- Responses use `Content-Type` when it declares a charset. A configured
  `ResponseCharset` must agree with it. JSON and XML also recognize Unicode
  byte order marks (BOMs). XML may declare its encoding in the prolog.
- JSONL reads the original bytes up to LF or CRLF before decoding each record.
  Record limits count bytes after HTTP decompression but before conversion
  to a Go string.
  An invalid record stops the stream; preceding callbacks are not rolled back.
- Do not set charsets on `FormatBinary`. Incoming binary replies stay byte-for-byte
  identical even when a server advertises a charset.

## Send JSON and read XML

The examples use the `goyla` package from the [quickstart](../README.md).
Given a context, logger and base URL, choose the formats once:

```go
type Book struct {
    XMLName xml.Name `xml:"book" json:"-"`
    ID      int      `xml:"id,attr" json:"id"`
    Title   string   `xml:"title" json:"title"`
}

client, err := goyla.NewClientWithResponse[Book](ctx, logger, false, baseURL,
    goyla.Options{
        RequestFormat:  goyla.FormatJSON,
        ResponseFormat: goyla.FormatXML,
    })
if err != nil {
    return err
}
book, status, err := client.Post("/books", Book{Title: "Alphan"})
```

A reply such as `<book id="7"><title>Alphan</title></book>` populates `*Book`.
Check `err` and `status` before reading fields. The decoder requires a single
root, uses strict XML parsing and rejects top-level directives such as DOCTYPE.
An `XMLName` tag checks the expected root. The built-in `Response` is not an
XML schema; its dynamic data and field-error map are intended for JSON.

## Override a single request

The package helpers accept clients created by this library. Each returns a
copy and an error. Like `Copy()`, they clear the default `data` destination,
so bind `WithCustomResponse` **after** selecting formats.

```go
xmlClient, err := goyla.WithFormat(client, goyla.FormatXML)
if err != nil {
    return err
}
book, status, err := xmlClient.Put("/books/7", Book{ID: 7, Title: "Alphan"})
```

`WithRequestFormat` changes only the outbound format. `WithResponseFormat`
changes only the response decoder and `Accept`. `FormatDefault` resets the
selected direction and removes its format header. The original client keeps
its settings. Helpers do not change `T`: choose a compatible model first.

For nonempty responses, explicit formats check `Content-Type` without guessing
or falling back. Parameters are allowed. JSON and XML also accept `+json` and
`+xml` media types respectively. XML accepts `text/xml`. JSONL also accepts
`application/jsonl` and `application/ndjson`. The default `Response` retains
its special handling of a nonempty HTTP 401. Empty bodies skip decoding.

## Collect records or process them as they arrive

For a finite list, create `NewClientWithResponse[[]Event]` with
`ResponseFormat: goyla.FormatJSONL`. `Get` returns `*[]Event` only after
all lines decode successfully. A single malformed line fails the whole call.

For incremental processing, use any client created by this package. The
callback's argument is one record, independent of the client's response type.

```go
err := goyla.StreamJSONL[Event](ctx, client, "/events", func(event Event) error {
    return process(ctx, event)
})
```

`StreamJSONL` sends a GET using the client's TLS, proxy, header and timeout
settings. HTTP/1.1 uses a dedicated connection. HTTP/2 and HTTP/3 use a
separate stream on the client's pool. It overrides `Accept` for that request.
A non-2xx status is an error and never reaches the callback. Callbacks run
sequentially. The first error stops processing. Use `errors.Is` for callback
errors. Records already delivered cannot be rolled back and are not replayed.

Canceling either context interrupts connected reads, including the wait for
response headers. Connection setup still depends on the dialer's timeout.
A blocking callback must observe its own context. `ReadTimeout` applies to
the full response, not to each record. Increase it for long-lived feeds.

## Limits and record boundaries

- With `MaxResponseBytes` set to zero, explicit response formats, streams,
  HTTP/2 and HTTP/3 use a 16 MiB limit, including line delimiters. Only
  HTTP/1.1 with `FormatDefault` and no `AcceptCompression` has no such cap.
  Set a positive value to limit all formats.
- `MaxJSONLLineBytes` defaults to 1 MiB per record, excluding LF or CRLF.
  It applies to both JSONL requests and responses. Negative limits are errors.
- One JSON value per line is required (UTF-8 by default). An empty line is
  not a record.
  A final line without LF is accepted at clean EOF. Errors identify the
  one-based line number. An interrupted final record is not delivered.
- The normal HTTP methods return `nil, -1, err` on format or decoding errors.
  Returned errors can include data from the server; filter them before logging.
