# Requests and responses

[Quickstart](../README.md) · [Formats and streaming](formats.md) · [Transport and TLS](transport.md) · [WebSockets](websocket.md)

## Choose a response model

We recommend the built-in `Response` as a general-purpose JSON envelope for
RESTful APIs when you control the response format. It gives callers a
consistent place to find the resource (`data`), a message (`message`), field
errors (`errors`) and pagination metadata (`total_count`). Use HTTP status
codes to describe the outcome of the request; `success` complements the
status code rather than replacing it.

REST does not prescribe a JSON schema. Choose the model that matches the API:

| Response body | How to read it |
| --- | --- |
| An envelope with `success`, `data` and optional metadata | Use `NewClient` or `NewClientWithOptions`. Both return a `Client` whose methods return `*Response`. |
| The same envelope with a known `data` type | Use `client.Copy().WithCustomResponse(&user)` to decode only `data` into `user`. |
| A different envelope, a bare resource or a top-level array | Use `NewClientWithResponse[T]` to model the [whole response](#use-a-custom-response-model) (since `v0.2.0`). |

For example, a successful create request might return HTTP 201 with this body:

```json
{
  "success": true,
  "message": "Created",
  "data": {"id": 42, "name": "Hakan"}
}
```

## Send JSON and decode a typed result

`JSON()` sets `Content-Type`; it does not select an encoder. With the
default request format, encode the request first and pass a `[]byte` to
`Post`, `Put` or `Patch`. `nil` sends no body. Other types, including
`string`, fail before the request is sent.

Add this function to the [quickstart](../README.md) program and import
`encoding/json`. It expects an API that accepts `POST /users` and returns the
201 response above, rather than the quickstart's read-only handler.

```go
type User struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

// createUser sends a name and decodes the data field of a 201 response.
func createUser(client goyla.Client, name string) (User, error) {
	body, err := json.Marshal(map[string]string{"name": name})
	if err != nil {
		return User{}, err
	}

	var user User
	req := client.Copy().JSON().WithCustomResponse(&user)
	resp, status, err := req.Post("/users", body)
	if err != nil {
		return User{}, err
	}
	if status != http.StatusCreated || !resp.GetSuccess() {
		return User{}, fmt.Errorf("create user failed (HTTP %d)", status)
	}
	if user.ID == 0 {
		return User{}, fmt.Errorf("create user returned no ID")
	}
	return user, nil
}
```

`WithCustomResponse` needs a copy and a non-nil pointer. It decodes `data`,
not the outer object. For a list, pass `&users` where `users` is a `[]User`.
A missing field can leave the destination unchanged, so use a new destination
for each request and validate the fields your application requires.

## Use a custom response model

`NewClientWithResponse` requires `v0.2.0` or later.

Suppose an existing API returns `{"result":{"id":42,"name":"Hakan"},"cursor":"next"}`.
The resource lives under `result`, and `cursor` belongs to the outer object.
Select the whole model once when creating the client. Use the `User` type
above and the logger from the [quickstart](../README.md).

```go
type UserResponse struct {
	Result User   `json:"result"`
	Cursor string `json:"cursor"`
	Reason string `json:"reason"`
}

// fetchUser reads a custom envelope without going through Response.Data.
func fetchUser(ctx context.Context, baseURL string) (*UserResponse, int, error) {
	client, err := goyla.NewClientWithResponse[UserResponse](
		ctx, quietLogger{}, false, baseURL, goyla.Options{},
	)
	if err != nil {
		return nil, -1, err
	}

	return client.Copy().JSON().Get("/users/42")
}
```

Pass `UserResponse`, not `*UserResponse`. The client has type
`TypedClient[UserResponse]`. `Get`, `Ping`, `Post`, `Put`, `Patch`,
`Query` and `Delete` each return `(*UserResponse, int, error)`. `Copy()` and header configuration keep
the same model. Use `User` for a bare resource or `[]User` for an array.
Do not use `WithCustomResponse` to change the envelope: it only binds `data`
on the default `Response`.

For a custom model the client decodes nonempty JSON bodies into `T` even on
HTTP 401. For example, `{"reason":"expired"}` populates `Reason`. Always
check the status before using `Result`. An empty body returns a pointer to a
zero value of `T`. If decoding fails, the result is `nil, -1, err`.

## Read the result in order

With the default model, every HTTP method returns `(*Response, int, error)`.
Check `err` before accessing `resp`, then check the HTTP status, then
interpret the API fields. The table below describes the default model.

| Server or client outcome | Result |
| --- | --- |
| Invalid request body, canceled context, transport failure or JSON decode failure | `nil, -1, err`. A decode failure loses the HTTP status. |
| HTTP 401 with a nonempty body | `Success` is false, `GetMessage()` is `"unauthorized"`, status is 401 and `err` is nil. The original body is not decoded. |
| Empty body, including HTTP 204 or an empty 401 | No JSON decoding. The status is preserved and `GetSuccess()` defaults to false. |
| Decodable JSON envelope, including a 4xx or 5xx | The decoded response and HTTP status are returned with a nil error. |

For endpoints that return **204 No Content**, check the status rather than
requiring `GetSuccess()`. For an untyped result, `GetDataFromPointer()`
returns the decoded value or `nil`; `GetData()` exposes the underlying pointer.
Use `GetErrors()` for field errors and `GetTotalCount()` for list metadata.

## Send an HTTP QUERY

`client.Query(path, body)` sends the safe, idempotent HTTP method defined in
[RFC 10008](https://datatracker.ietf.org/doc/rfc10008/). The body describes a
read-only query. It is not converted to URL parameters. The server must support
`QUERY` and the query language you send.

For an endpoint accepting JSON, select the request encoder on a copy:

```go
search, err := goyla.WithRequestFormat(client, goyla.FormatJSON)
if err != nil {
    return err
}
filter := struct {
    Name string `json:"name"`
}{Name: "Bilge"}
resp, status, err := search.Query("/users?page=2", filter)
```

Check the error and status [as for other requests](#read-the-result-in-order).
For pre-encoded bytes, use a client with the default request format and set
`Content-Type` explicitly, for example with `client.Copy().JSON()`. Goyla
rejects a missing or malformed media type before dispatch. An explicit codec
requires a compatible media type. You are responsible for matching raw bytes
to their declared query language.

Goyla does not silently substitute POST or GET, follow a redirect, discover
query formats or cache results. A retryable connection failure may resend the
body; timeouts and HTTP error statuses do not trigger replay. If you cache
results yourself, include the query body and its metadata in your cache key.

**Upgrading to v0.6.0:** external implementations and mocks of `TypedClient[T]`
(including `Client`) must add `Query(path string, body any) (*T, int, error)`.
Clients returned by Goyla's constructors already implement it.

## Check an endpoint with HEAD

`Ping` uses HTTP HEAD. Pass `nil` to check the configured base URL as-is,
including its path. For a base URL ending in `/api`, `client.Ping(nil)` checks
`/api` and `client.Ping("/health")` checks `/api/health`. An empty string or a
nil `*string` behaves like `nil`. A non-nil `*string` supplies the suffix.
Other types return an error before sending a request.

Use the same client or request copy as for `Get`. Its context, headers, proxy
route, TLS verification, connection pool and timeout policy still apply.

```go
_, status, err := client.Ping("/health")
if err != nil {
    return err
}
if status < 200 || status >= 300 {
    return fmt.Errorf("health check returned HTTP %d", status)
}
```

HEAD responses have no body. A response such as 401 or 405 means the server
answered, not that the endpoint is healthy. Check the status instead of
`GetSuccess()`. No GET fallback is attempted. As with `Get`, a transport
failure returns `nil, -1, err`.

## Build independent requests

- Use an absolute base URL without a trailing slash or query string. The
  client appends the path directly. Start paths with `/` and encode query
  values with `url.Values.Encode()`. The effective scheme, host and port must
  match the base URL before any client headers are attached. This applies to
  `Ping` and `StreamJSONL` too. To change hosts, create a separate client.
- `Get`, `Ping` and `Delete` take a path. `Post`, `Put`, `Patch` and `Query`
  also take a body.
- `Copy()` clones the current headers and clears the custom response target.
  Configure the base once, then create a copy **before** setting request-only
  headers. Each request captures its data destination before dispatch. A later
  binding does not retarget an earlier response, but the destination object
  itself is not cloned. Use a separate copy and pointer for each request.
- `AddRequestHeader` replaces a value; `RemoveRequestHeader` deletes it.
  `JSON` and `Binary` accept an optional header map. Only the first map is used.
- `Auth(token, secret)` sets `x-api-token` and `x-api-secret`, not a Bearer
  header. `OTC(session)` sets `x-otc-session`. Use HTTPS and attach credentials
  to a request copy, not a base shared across users.
- `WithCustomName("catalog")` sets `Client` to `go-http-client/catalog/0.6.0`.
  `User-Agent` also includes the operating system and architecture.

## Binary requests and MessagePack

`Binary()` sets the request content type to `application/octet-stream` with a
UTF-8 charset. It does **not** make the client return raw response bytes.
Select `FormatBinary` with a `[]byte` model to receive bytes. See the
[format guide](formats.md). The default client still expects JSON, except
for the 401 case above. A bare JSON object such as `{"name":"Hakan"}` does not
populate `data`.

For manual serialization, `NewResponse` and `NewRawResponse` create envelopes
with UUIDv4 IDs. `MarshallJSON()` and `MarshallMsgpack()` encode the envelope.
`UnmarshallJSON()` and `UnmarshallMsgpack()` decode into the **`Data` field**,
not the entire envelope. `WithMsgPacked()` does not switch the HTTP decoder.
