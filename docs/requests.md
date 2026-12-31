# Requests and responses

[Quickstart](../README.md) · [Transport and TLS](transport.md)

Use this client when the API returns a JSON **envelope**: a top-level object
with metadata and a `data` field. For example, a successful create request
might return HTTP 201 with this body:

```json
{
  "success": true,
  "message": "Created",
  "data": {"id": 42, "name": "Ada"}
}
```

## Send JSON and decode a typed result

`JSON()` sets `Content-Type`; it does not marshal a Go value. Encode the
request first, then pass a `[]byte` to `Post`, `Put` or `Patch`. `nil` sends
no body. Other types, including `string`, fail before the request is sent.

Add this function to the [quickstart](../README.md) program and import
`encoding/json`. It expects an API that accepts `POST /users` and returns the
201 response above, rather than the quickstart's read-only handler.

```go
type User struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

// createUser sends a name and decodes the data field of a 201 response.
func createUser(client httpclient.Client, name string) (User, error) {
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

## Read the result in order

Every HTTP method returns `(*Response, int, error)`. Check `err` before
accessing `resp`, then check the HTTP status, then interpret the API fields.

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

## Build independent requests

- Use an absolute base URL without a trailing slash or query string. The
  client appends the path directly. Start paths with `/` and encode query
  values with `url.Values.Encode()`.
- `Get` and `Delete` take a path. `Post`, `Put` and `Patch` also take a body.
- `Copy()` clones the current headers and clears the custom response target.
  Configure the base once, then create a copy **before** setting request-only
  headers. Do not share a mutable copy or response destination across requests.
- `AddRequestHeader` replaces a value; `RemoveRequestHeader` deletes it.
  `JSON` and `Binary` accept an optional header map. Only the first map is used.
- `Auth(token, secret)` sets `x-api-token` and `x-api-secret`, not a Bearer
  header. `OTC(session)` sets `x-otc-session`. Use HTTPS and attach credentials
  to a request copy, not a base shared across users.
- `WithCustomName("catalog")` sets `Client` to `go-http-client/catalog/0.1.0`.
  `User-Agent` also includes the operating system and architecture.

## Binary requests and MessagePack

`Binary()` sets the request content type to `application/octet-stream` with a
UTF-8 charset. It does **not** make the client return raw response bytes.
The HTTP methods still expect a JSON envelope for nonempty bodies, except for
the 401 case above. A bare JSON object such as `{"name":"Ada"}` does not
populate `data`.

For manual serialization, `NewResponse` and `NewRawResponse` create envelopes
with UUIDv4 IDs. `MarshallJSON()` and `MarshallMsgpack()` encode the envelope.
`UnmarshallJSON()` and `UnmarshallMsgpack()` decode into the **`Data` field**,
not the entire envelope. `WithMsgPacked()` does not switch the HTTP decoder.
