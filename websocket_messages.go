package goyla

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"os"
	"reflect"
	"time"
	"unicode/utf8"

	"github.com/fasthttp/websocket"
	"github.com/vmihailenco/msgpack/v5"
)

// write hands a single message to the writer. After the handoff the caller
// waits for the actual write, so its buffer can be reused on return.
func (s *WebSocket) write(kind int, data []byte) error {
	if len(data) > s.limit {
		return websocket.ErrReadLimit
	}
	if kind == websocket.TextMessage && !utf8.Valid(data) {
		return errors.New("goyla: invalid WebSocket UTF-8")
	}
	msg := socketMessage{kind: kind, data: data, result: make(chan error, 1)}
	select {
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	case <-time.After(s.writeTimeout):
		return os.ErrDeadlineExceeded
	case s.outgoing <- msg:
		return <-msg.result
	}
}

// read consumes one complete message. A type mismatch never guesses a codec
// or consumes another message to try to recover.
func (s *WebSocket) read(kind int) ([]byte, error) {
	msg, ok := <-s.incoming
	if !ok {
		return nil, context.Cause(s.ctx)
	}
	if msg.kind != kind {
		return nil, errors.New("goyla: unexpected WebSocket message type")
	}
	return msg.data, nil
}

// WriteText sends one UTF-8 text message.
func (s *WebSocket) WriteText(text string) error {
	return s.write(websocket.TextMessage, []byte(text))
}

// ReadText receives one UTF-8 text message.
func (s *WebSocket) ReadText() (string, error) {
	data, err := s.read(websocket.TextMessage)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// WriteBinary sends one uninterpreted binary message.
func (s *WebSocket) WriteBinary(data []byte) error {
	return s.write(websocket.BinaryMessage, data)
}

// ReadBinary returns a binary message owned by the caller.
func (s *WebSocket) ReadBinary() ([]byte, error) {
	return s.read(websocket.BinaryMessage)
}

// WriteJSON sends one JSON value as a text message.
func (s *WebSocket) WriteJSON(value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return s.write(websocket.TextMessage, data)
}

// ReadJSON decodes one complete text message into dst, a non-nil pointer.
func (s *WebSocket) ReadJSON(dst any) error {
	data, err := s.read(websocket.TextMessage)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}

// WriteJSONL sends a slice or array as one message containing LF-delimited JSON.
func (s *WebSocket) WriteJSONL(rows any) error {
	data, err := encodeJSONL(rows, s.lineLimit, charset{})
	if err != nil {
		return err
	}
	return s.write(websocket.TextMessage, data)
}

// ReadJSONL replaces the destination slice only after the complete message
// has decoded successfully. A record cannot span two WebSocket messages.
func (s *WebSocket) ReadJSONL(dst any) error {
	v := reflect.ValueOf(dst)
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Slice {
		return errors.New("goyla: WebSocket JSONL requires a pointer to a slice")
	}
	data, err := s.read(websocket.TextMessage)
	if err != nil {
		return err
	}
	rows := reflect.New(v.Elem().Type()).Elem()
	if err := decodeJSONL(data, rows, s.lineLimit, charset{}); err != nil {
		return err
	}
	v.Elem().Set(rows)
	return nil
}

// WriteXML sends a single UTF-8 XML document as a text message.
func (s *WebSocket) WriteXML(value any) error {
	data, err := xml.Marshal(value)
	if err != nil {
		return err
	}
	return s.write(websocket.TextMessage, data)
}

// ReadXML decodes one XML document from a text message into dst.
func (s *WebSocket) ReadXML(dst any) error {
	data, err := s.read(websocket.TextMessage)
	if err != nil {
		return err
	}
	return decodeXML(data, dst, charset{name: "utf-8"})
}

// WriteMsgpack sends one MessagePack value as a binary message.
func (s *WebSocket) WriteMsgpack(value any) error {
	data, err := msgpack.Marshal(value)
	if err != nil {
		return err
	}
	return s.write(websocket.BinaryMessage, data)
}

// ReadMsgpack decodes exactly one MessagePack value from a binary message.
func (s *WebSocket) ReadMsgpack(dst any) error {
	data, err := s.read(websocket.BinaryMessage)
	if err != nil {
		return err
	}
	r := bytes.NewReader(data)
	if err := msgpack.NewDecoder(r).Decode(dst); err != nil {
		return err
	}
	if r.Len() != 0 {
		return errors.New("goyla: trailing MessagePack data")
	}
	return nil
}
