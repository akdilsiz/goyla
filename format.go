package goyla

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"

	"github.com/valyala/fasthttp"
)

// Format selects an explicit request encoder or response decoder.
type Format uint8

const (
	// FormatDefault preserves byte-only requests and JSON response decoding.
	FormatDefault Format = iota
	// FormatJSON uses application/json.
	FormatJSON
	// FormatJSONL uses application/x-ndjson, one JSON value per line.
	FormatJSONL
	// FormatXML uses application/xml and a single XML document.
	FormatXML
	// FormatBinary sends or receives an uninterpreted []byte.
	FormatBinary
)

const (
	// DefaultMaxResponseBytes bounds explicit response formats and JSONL streams.
	DefaultMaxResponseBytes = 16 << 20
	// DefaultMaxJSONLLineBytes excludes the LF or CRLF record delimiter.
	DefaultMaxJSONLLineBytes = 1 << 20
)

// formats is copied by value. Format changes never mutate another client's decoder.
type formats struct {
	request, response  Format
	out, in            charset
	maxBytes, maxLine  int
	requestCompression Compression
	acceptEncoding     string
}

// mediaType returns the canonical HTTP media type for an explicit format.
func (f Format) mediaType() string {
	switch f {
	case FormatJSON:
		return "application/json"
	case FormatJSONL:
		return "application/x-ndjson"
	case FormatXML:
		return "application/xml"
	case FormatBinary:
		return "application/octet-stream"
	default:
		return ""
	}
}

// accepts checks the declared media type without guessing from the body.
func (f Format) accepts(media string) bool {
	if media == f.mediaType() {
		return true
	}
	switch f {
	case FormatXML:
		return media == "text/xml" || strings.HasSuffix(media, "+xml")
	case FormatJSON:
		return strings.HasSuffix(media, "+json")
	case FormatJSONL:
		return media == "application/jsonl" || media == "application/ndjson"
	default:
		return false
	}
}

// validateFormats rejects incompatible models before any network operation.
func validateFormats[T any](f formats) error {
	if f.request > FormatBinary || f.response > FormatBinary {
		return errors.New("http_client: unknown format")
	}
	// Leave room for a one-byte overflow probe and a CRLF delimiter.
	invalidTotal := f.maxBytes < 0 || f.maxBytes == math.MaxInt
	invalidLine := f.maxLine < 0 || f.maxLine > math.MaxInt-2
	if invalidTotal || invalidLine {
		return errors.New("http_client: invalid response or JSONL line limit")
	}
	if err := f.out.validate(f.request); err != nil {
		return err
	}
	if err := f.in.validate(f.response); err != nil {
		return err
	}
	t := reflect.TypeFor[T]()
	switch f.response {
	case FormatXML:
		if t.Kind() != reflect.Struct || t == reflect.TypeFor[Response]() {
			return errors.New("http_client: XML requires a custom struct response")
		}
	case FormatJSONL:
		if t.Kind() != reflect.Slice {
			return errors.New("http_client: JSONL requires a slice response")
		}
	case FormatBinary:
		if t != reflect.TypeFor[[]byte]() {
			return errors.New("http_client: binary responses require []byte")
		}
	}
	return nil
}

// WithFormat returns a copy with both directions set to format.
func WithFormat[T any](c TypedClient[T], format Format) (TypedClient[T], error) {
	return withFormats(c, &format, &format)
}

// WithRequestFormat returns a copy that sends format and keeps its response decoder.
func WithRequestFormat[T any](c TypedClient[T], format Format) (TypedClient[T], error) {
	return withFormats(c, &format, nil)
}

// WithResponseFormat returns a copy that requests and decodes format.
func WithResponseFormat[T any](c TypedClient[T], format Format) (TypedClient[T], error) {
	return withFormats(c, nil, &format)
}

// withFormats changes only the selected directions on a private header copy.
func withFormats[T any](c TypedClient[T], request, response *Format) (TypedClient[T], error) {
	base, ok := c.(*client[T])
	if !ok || base == nil {
		return nil, errors.New("http_client: format helpers require a client created by this package")
	}
	r := base.copy()
	if request != nil {
		r.formats.request = *request
		r.setFormatHeader(fasthttp.HeaderContentType, *request)
	}
	if response != nil {
		r.formats.response = *response
		r.setFormatHeader(fasthttp.HeaderAccept, *response)
	}
	if err := validateFormats[T](r.formats); err != nil {
		return nil, err
	}
	return r, nil
}

// setFormatHeader changes only the selected direction on a new client or copy.
func (r *client[T]) setFormatHeader(key string, f Format) {
	media := f.mediaType()
	if key == fasthttp.HeaderContentType && r.formats.out.name != "" {
		if f == FormatDefault {
			media = FormatJSON.mediaType()
		}
		media += "; charset=" + r.formats.out.name
	}
	if media == "" {
		r.headers.Del(key)
		return
	}
	r.headers.Set(key, media)
}

// setBody serializes the request before any HTTP content coding is applied.
func (r *client[T]) setBody(req *fasthttp.Request, body any) error {
	if body == nil {
		return nil
	}
	if raw, ok := body.([]byte); ok {
		if r.formats.request == FormatJSONL {
			err := readJSONL(bytes.NewReader(raw), len(raw), r.formats.lineLimit(), r.formats.out, func(line []byte) error {
				if !json.Valid(line) {
					return errors.New("invalid JSON record")
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		req.SetBody(raw)
		return nil
	}

	var data []byte
	var err error
	switch r.formats.request {
	case FormatJSON:
		data, err = json.Marshal(body)
	case FormatXML:
		data, err = xml.Marshal(body)
	case FormatJSONL:
		var buf bytes.Buffer
		err = encodeJSONL(&buf, body, r.formats.lineLimit(), 0, r.formats.out)
		data = buf.Bytes()
	default:
		return fmt.Errorf("http_client: body must be []byte, got %T", body)
	}
	if err != nil {
		return err
	}
	if r.formats.request != FormatJSONL {
		data, err = r.formats.out.encode(data, r.formats.request)
		if err != nil {
			return err
		}
	}
	req.SetBody(data)
	return nil
}

// responseLimit bounds opt-in formats and streams, not legacy unbounded replies.
func (f formats) responseLimit() int {
	if f.maxBytes > 0 {
		return f.maxBytes
	}
	return DefaultMaxResponseBytes
}

// readBody checks the decoded size after responseReader bounds the wire bytes.
func (f formats) readBody(resp *fasthttp.Response) ([]byte, error) {
	if !resp.IsBodyStream() {
		return resp.Body(), nil
	}
	reader, err := f.responseReader(resp)
	if err != nil {
		return nil, err
	}
	limit := f.responseLimit()
	body, err := io.ReadAll(io.LimitReader(reader, int64(limit)+1))
	if closeErr := reader.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	if len(body) > limit {
		return nil, fasthttp.ErrBodyTooLarge
	}
	return body, nil
}

// decode selects a single decoder. No other format is tried on failure.
func (r *client[T]) decode(body []byte, contentType []byte, result *T) error {
	f := r.formats.response
	cs, err := f.responseCharset(contentType, r.formats.in)
	if err != nil {
		return err
	}
	switch f {
	case FormatJSONL:
		return decodeJSONL(body, reflect.ValueOf(result).Elem(), r.formats.lineLimit(), cs)
	case FormatBinary:
		// readBody owns these bytes; they must outlive the fasthttp response.
		reflect.ValueOf(result).Elem().SetBytes(body)
		return nil
	}
	body, cs, err = documentCharset(body, cs)
	if err != nil {
		return err
	}
	if cs.name != "" {
		body, err = cs.decode(body)
		if err != nil {
			return err
		}
	}
	if f == FormatXML {
		return decodeXML(body, result, cs)
	}
	return json.Unmarshal(body, result)
}

// decodeXML accepts one root element, not a stream of adjacent documents.
func decodeXML(body []byte, target any, cs charset) error {
	d := xml.NewDecoder(bytes.NewReader(body))
	d.CharsetReader = cs.xmlReader
	seen := false
	for {
		token, err := d.Token()
		if err == io.EOF && seen {
			return nil
		}
		if err != nil {
			return err
		}
		switch v := token.(type) {
		case xml.StartElement:
			if seen {
				return errors.New("http_client: multiple XML roots")
			}
			if err := d.DecodeElement(target, &v); err != nil {
				return err
			}
			seen = true
		case xml.CharData:
			if len(bytes.TrimSpace(v)) != 0 {
				return errors.New("http_client: text outside XML root")
			}
		case xml.ProcInst:
			if v.Target == "xml" && cs.name != "" && cs.name != "utf-8" && xmlUTF8Declaration.Match(v.Inst) {
				return errors.New("http_client: conflicting XML encoding declaration")
			}
		case xml.Directive:
			return errors.New("http_client: XML directives are not supported")
		}
	}
}
