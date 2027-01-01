package goyla

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"

	"github.com/valyala/fasthttp"
)

// lineLimit returns the maximum size of a JSON value before its delimiter.
func (f formats) lineLimit() int {
	if f.maxLine > 0 {
		return f.maxLine
	}
	return DefaultMaxJSONLLineBytes
}

// encodeJSONL writes one LF-delimited value per row. A positive maxTotal
// stops a WebSocket batch early; HTTP requests retain their existing limits.
func encodeJSONL(buf *bytes.Buffer, body any, maxLine, maxTotal int, cs charset) error {
	rows := reflect.ValueOf(body)
	if rows.Kind() != reflect.Slice && rows.Kind() != reflect.Array {
		return errors.New("http_client: JSONL request requires a slice or array")
	}
	enc := json.NewEncoder(buf)
	for i := 0; i < rows.Len(); i++ {
		start := buf.Len()
		if err := enc.Encode(rows.Index(i).Interface()); err != nil {
			return fmt.Errorf("http_client: JSONL line %d: %w", i+1, err)
		}
		if cs.name != "" && cs.name != "utf-8" {
			// Transcode only the record. The trailing LF is always a wire byte.
			line, err := cs.encode(buf.Bytes()[start:buf.Len()-1], FormatJSONL)
			if err != nil {
				return fmt.Errorf("http_client: JSONL line %d: %w", i+1, err)
			}
			buf.Truncate(start)
			buf.Write(line)
			buf.WriteByte('\n')
		}
		if buf.Len()-start-1 > maxLine {
			return fmt.Errorf("http_client: JSONL line %d exceeds %d bytes", i+1, maxLine)
		}
		if maxTotal > 0 && buf.Len() > maxTotal {
			return fasthttp.ErrBodyTooLarge
		}
	}
	return nil
}

// decodeJSONL appends fresh elements to a slice validated by validateFormats.
func decodeJSONL(body []byte, dst reflect.Value, maxLine int, cs charset) error {
	return readJSONL(bytes.NewReader(body), len(body), maxLine, cs, func(line []byte) error {
		item := reflect.New(dst.Type().Elem())
		if err := json.Unmarshal(line, item.Interface()); err != nil {
			return err
		}
		dst.Set(reflect.Append(dst, item.Elem()))
		return nil
	})
}

// readJSONL counts wire bytes including delimiters. A partial record is
// accepted only at a clean EOF, never after a read failure or limit breach.
func readJSONL(src io.Reader, total, maxLine int, cs charset, visit func([]byte) error) error {
	r := bufio.NewReader(io.LimitReader(src, int64(total)+1))
	var record []byte
	for n := 1; ; {
		part, err := r.ReadSlice('\n')
		total -= len(part)
		if total < 0 {
			return fmt.Errorf("http_client: JSONL line %d: %w", n, fasthttp.ErrBodyTooLarge)
		}
		if err != nil && err != io.EOF && err != bufio.ErrBufferFull {
			return fmt.Errorf("http_client: JSONL line %d: %w", n, err)
		}
		if len(record)+len(part) > maxLine+2 {
			return fmt.Errorf("http_client: JSONL line %d exceeds %d bytes", n, maxLine)
		}
		record = append(record, part...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err == io.EOF && len(record) == 0 {
			return nil
		}
		if len(record) > 0 && record[len(record)-1] == '\n' {
			record = bytes.TrimSuffix(record[:len(record)-1], []byte{'\r'})
		}
		if len(record) > maxLine {
			return fmt.Errorf("http_client: JSONL line %d exceeds %d bytes", n, maxLine)
		}
		// Split and enforce byte limits on the wire before expanding to UTF-8.
		line, decodeErr := cs.decode(record)
		if decodeErr != nil {
			return fmt.Errorf("http_client: JSONL line %d: %w", n, decodeErr)
		}
		if visitErr := visit(line); visitErr != nil {
			return fmt.Errorf("http_client: JSONL line %d: %w", n, visitErr)
		}
		if err == io.EOF {
			return nil
		}
		record = record[:0]
		n++
	}
}
