package http_client

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime"
	"reflect"
	"regexp"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/valyala/fasthttp"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/ianaindex"
)

// charset is immutable. Stateful encoders and decoders are created per payload.
type charset struct {
	name  string
	codec encoding.Encoding
}

// lookupCharset normalizes common aliases and emits only canonical MIME names.
func lookupCharset(label string) (charset, error) {
	if label == "" {
		return charset{}, nil
	}
	label = strings.ToLower(strings.TrimSpace(label))
	switch label {
	case "utf8":
		label = "utf-8"
	case "ascii":
		label = "us-ascii"
	case "sjis", "shift-jis":
		label = "shift_jis"
	case "cp1250", "cp1251", "cp1252", "cp1253", "cp1254", "cp1255", "cp1256", "cp1257", "cp1258":
		label = "windows-" + label[2:]
	}
	codec, err := ianaindex.MIME.Encoding(label)
	if err != nil || codec == nil {
		return charset{}, errors.New("http_client: unsupported charset")
	}
	name, err := ianaindex.MIME.Name(codec)
	if err != nil {
		return charset{}, err
	}
	return charset{name: strings.ToLower(name), codec: codec}, nil
}

// validate rejects charsets that change binary semantics or JSONL framing.
func (cs charset) validate(format Format) error {
	if cs.name == "" {
		return nil
	}
	if format == FormatBinary {
		return errors.New("http_client: binary data has no charset")
	}
	if format == FormatJSONL {
		// Records must be independently decodable and use ASCII CR/LF bytes.
		delimiters, err := cs.codec.NewEncoder().String("\r\n")
		if err != nil || delimiters != "\r\n" {
			return errors.New("http_client: JSONL requires ASCII-compatible line endings")
		}
	}
	return nil
}

// responseCharset resolves the HTTP declaration and rejects conflicts with an
// explicitly selected response charset. Binary replies are never transcoded.
func (f Format) responseCharset(header []byte, selected charset) (charset, error) {
	media, params, err := mime.ParseMediaType(string(header))
	if f != FormatDefault && (err != nil || !f.accepts(media)) {
		return charset{}, fmt.Errorf("http_client: expected response Content-Type %s", f.mediaType())
	}
	if f == FormatBinary {
		return charset{}, nil
	}
	if label, ok := params["charset"]; ok {
		declared, err := lookupCharset(label)
		if err != nil || declared.name == "" {
			return charset{}, errors.New("http_client: unsupported response charset")
		}
		if selected.name != "" && selected.name != declared.name {
			return charset{}, errors.New("http_client: response charset conflicts with Content-Type")
		}
		selected = declared
	}
	return selected, selected.validate(f)
}

// encode converts a serialized UTF-8 document or one JSONL record to wire bytes.
func (cs charset) encode(data []byte, format Format) ([]byte, error) {
	if cs.name == "" || cs.name == "utf-8" {
		return data, nil
	}
	if cs.name == "us-ascii" {
		return asciiDocument(data, format)
	}
	if format == FormatXML {
		declaration := `<?xml version="1.0" encoding="` + cs.name + `"?>` + "\n"
		data = append([]byte(declaration), data...)
	}
	return cs.codec.NewEncoder().Bytes(data)
}

// asciiDocument keeps Unicode text representable on ASCII-only connections.
// JSON uses UTF-16 escape pairs above U+FFFF; XML uses scalar references.
func asciiDocument(data []byte, format Format) ([]byte, error) {
	var out bytes.Buffer
	for _, r := range string(data) {
		switch {
		case r < utf8.RuneSelf:
			out.WriteByte(byte(r))
		case format == FormatXML:
			fmt.Fprintf(&out, "&#x%X;", r)
		case r > 0xffff:
			hi, lo := utf16.EncodeRune(r)
			fmt.Fprintf(&out, `\u%04X\u%04X`, hi, lo)
		default:
			fmt.Fprintf(&out, `\u%04X`, r)
		}
	}
	if format == FormatXML {
		// Numeric references are not interpreted in CDATA or markup names.
		// Reject any transformation that would change the XML token values.
		original := xml.NewDecoder(bytes.NewReader(data))
		converted := xml.NewDecoder(bytes.NewReader(out.Bytes()))
		for {
			a, err := original.RawToken()
			b, other := converted.RawToken()
			if err == io.EOF && other == io.EOF {
				break
			}
			if err != nil || other != nil || !reflect.DeepEqual(a, b) {
				return nil, errors.New("http_client: XML markup cannot be represented in ASCII")
			}
		}
	}
	return out.Bytes(), nil
}

// decode converts a complete value to UTF-8. Some x/text decoders replace bad
// bytes instead of returning an error; reject lossy replacements explicitly.
func (cs charset) decode(data []byte) ([]byte, error) {
	if cs.name == "" || cs.name == "utf-8" {
		if !utf8.Valid(data) {
			return nil, encoding.ErrInvalidUTF8
		}
		return data, nil
	}
	decoded, err := cs.codec.NewDecoder().Bytes(data)
	if err != nil {
		return nil, err
	}
	if bytes.ContainsRune(decoded, utf8.RuneError) {
		roundTrip, err := cs.codec.NewEncoder().Bytes(decoded)
		if err != nil || !bytes.Equal(roundTrip, data) {
			return nil, errors.New("http_client: invalid encoded text")
		}
	}
	return decoded, nil
}

// documentCharset resolves Unicode byte order before parsing JSON or XML.
func documentCharset(data []byte, cs charset) ([]byte, charset, error) {
	var bom string
	switch {
	case bytes.HasPrefix(data, []byte{0xef, 0xbb, 0xbf}):
		bom = "utf-8"
		data = data[3:]
	case bytes.HasPrefix(data, []byte{0xff, 0xfe}):
		bom = "utf-16le"
		data = data[2:]
	case bytes.HasPrefix(data, []byte{0xfe, 0xff}):
		bom = "utf-16be"
		data = data[2:]
	default:
		return data, cs, nil
	}
	utf16Order := cs.name == "utf-16" && strings.HasPrefix(bom, "utf-16")
	if cs.name != "" && cs.name != bom && !utf16Order {
		return nil, charset{}, errors.New("http_client: charset conflicts with Unicode byte order mark")
	}
	resolved, err := lookupCharset(bom)
	return data, resolved, err
}

// encoding/xml bypasses CharsetReader for UTF-8 declarations. Check that
// case separately so a conflicting HTTP encoding never silently wins.
var xmlUTF8Declaration = regexp.MustCompile(`(?:^|\s)encoding\s*=\s*(?i:"utf-8"|'utf-8')`)

// xmlReader handles an XML declaration when HTTP supplied no charset. If the
// document was already transcoded, the declaration must agree with that choice.
func (cs charset) xmlReader(label string, input io.Reader) (io.Reader, error) {
	declared, err := lookupCharset(label)
	if err != nil {
		return nil, err
	}
	if cs.name != "" {
		utf16Order := declared.name == "utf-16" && strings.HasPrefix(cs.name, "utf-16")
		if cs.name != declared.name && !utf16Order {
			return nil, errors.New("http_client: conflicting XML encoding declaration")
		}
		return input, nil
	}
	data, err := io.ReadAll(input)
	if err != nil {
		return nil, err
	}
	decoded, err := declared.decode(data)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(decoded), nil
}

// WithCharset returns a client copy with both text directions set to label.
func WithCharset[T any](c TypedClient[T], label string) (TypedClient[T], error) {
	return withCharsets(c, &label, &label)
}

// WithRequestCharset returns a copy with a different outbound text encoding.
func WithRequestCharset[T any](c TypedClient[T], label string) (TypedClient[T], error) {
	return withCharsets(c, &label, nil)
}

// WithResponseCharset returns a copy that expects label, or detects it for "".
func WithResponseCharset[T any](c TypedClient[T], label string) (TypedClient[T], error) {
	return withCharsets(c, nil, &label)
}

// withCharsets applies encoding choices to a private copy, never to a shared client.
func withCharsets[T any](c TypedClient[T], request, response *string) (TypedClient[T], error) {
	base, ok := c.(*client[T])
	if !ok || base == nil {
		return nil, errors.New("http_client: charset helpers require a client created by this package")
	}
	r := base.copy()
	var err error
	if request != nil {
		r.formats.out, err = lookupCharset(*request)
		if err != nil {
			return nil, err
		}
		r.setFormatHeader(fasthttp.HeaderContentType, r.formats.request)
	}
	if response != nil {
		r.formats.in, err = lookupCharset(*response)
		if err != nil {
			return nil, err
		}
	}
	if err := validateFormats[T](r.formats); err != nil {
		return nil, err
	}
	return r, nil
}
