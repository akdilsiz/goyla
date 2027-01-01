package goyla

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"os"
	"reflect"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/fasthttp/websocket"
	"github.com/valyala/fasthttp"
	"github.com/vmihailenco/msgpack/v5"
)

// Retain ordinary payloads, not an occasional multi-megabyte message.
const maxPooledWriteBytes = 64 << 10

// socketWrite is leased to one caller until the writer replies. The pool
// never owns the caller's binary input or any connection-specific state.
type socketWrite struct {
	buf    bytes.Buffer
	result chan error
	timer  *time.Timer
	entry  queuedWrite
}

var socketWrites sync.Pool

// acquireSocketWrite gives concurrent callers independent completion channels.
func acquireSocketWrite() *socketWrite {
	if w, ok := socketWrites.Get().(*socketWrite); ok {
		return w
	}
	return &socketWrite{result: make(chan error, 1)}
}

// reset clears owned data on success, encoding failure, timeout and cancellation.
func (w *socketWrite) reset() {
	clear(w.buf.Bytes())
	if w.buf.Cap() > maxPooledWriteBytes {
		w.buf = bytes.Buffer{}
	} else {
		w.buf.Reset()
	}
}

// release returns only an idle writer with no outstanding result.
func (w *socketWrite) release() {
	w.reset()
	socketWrites.Put(w)
}

// write times out only before handoff. After handoff, even cancellation must
// wait for the writer to finish using data before the caller can release it.
func (s *WebSocket) write(w *socketWrite, kind int, data []byte) error {
	if len(data) > s.limit {
		return websocket.ErrReadLimit
	}
	if kind == websocket.TextMessage && !utf8.Valid(data) {
		return errors.New("goyla: invalid WebSocket UTF-8")
	}
	var deadline time.Time
	if s.options.OutgoingQueueSize > 0 {
		deadline = time.Now().Add(s.writeTimeout)
	}
	if w.timer == nil {
		w.timer = time.NewTimer(s.writeTimeout)
	} else {
		w.timer.Reset(s.writeTimeout)
	}
	msg := socketMessage{kind: kind, data: data, result: w.result}
	if s.options.OutgoingQueueSize > 0 {
		defer w.timer.Stop()
		return s.enqueueWrite(&w.entry, msg, deadline, w.timer.C)
	}
	select {
	case <-s.ctx.Done():
		w.timer.Stop()
		return context.Cause(s.ctx)
	case <-w.timer.C:
		return os.ErrDeadlineExceeded
	case s.outgoing <- msg:
		w.timer.Stop()
		return <-w.result
	}
}

// read consumes one complete message. A type mismatch never guesses a codec
// or consumes another message to try to recover.
func (s *WebSocket) read(kind int) ([]byte, error) {
	msg, ok := <-s.incoming
	if !ok {
		return nil, context.Cause(s.ctx)
	}
	s.queue.mu.Lock()
	s.queue.releaseBytes(len(msg.data))
	s.queue.mu.Unlock()
	if msg.kind != kind {
		return nil, errors.New("goyla: unexpected WebSocket message type")
	}
	return msg.data, nil
}

// WriteText sends one UTF-8 text message.
func (s *WebSocket) WriteText(text string) error {
	if len(text) > s.limit {
		return websocket.ErrReadLimit
	}
	w := acquireSocketWrite()
	defer w.release()
	w.buf.WriteString(text)
	return s.write(w, websocket.TextMessage, w.buf.Bytes())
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
	w := acquireSocketWrite()
	defer w.release()
	return s.write(w, websocket.BinaryMessage, data)
}

// ReadBinary returns a binary message owned by the caller.
func (s *WebSocket) ReadBinary() ([]byte, error) {
	return s.read(websocket.BinaryMessage)
}

// WriteJSON sends one JSON value as a text message.
func (s *WebSocket) WriteJSON(value any) error {
	w := acquireSocketWrite()
	defer w.release()
	if err := json.NewEncoder(&w.buf).Encode(value); err != nil {
		return err
	}
	// Encoder adds LF; keep the exact bytes previously sent by json.Marshal.
	return s.write(w, websocket.TextMessage, bytes.TrimSuffix(w.buf.Bytes(), []byte{'\n'}))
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
	w := acquireSocketWrite()
	defer w.release()
	if err := encodeJSONL(&w.buf, rows, s.lineLimit, s.limit, charset{}); err != nil {
		// Match the other WebSocket writes when the encoder stops a large batch early.
		if errors.Is(err, fasthttp.ErrBodyTooLarge) && w.buf.Len() > s.limit {
			return websocket.ErrReadLimit
		}
		return err
	}
	return s.write(w, websocket.TextMessage, w.buf.Bytes())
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
	w := acquireSocketWrite()
	defer w.release()
	enc := xml.NewEncoder(&w.buf)
	if err := enc.Encode(value); err != nil {
		return err
	}
	if err := enc.Close(); err != nil {
		return err
	}
	return s.write(w, websocket.TextMessage, w.buf.Bytes())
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
	w := acquireSocketWrite()
	defer w.release()
	enc := msgpack.GetEncoder()
	enc.Reset(&w.buf)
	err := enc.Encode(value)
	msgpack.PutEncoder(enc)
	if err != nil {
		return err
	}
	return s.write(w, websocket.BinaryMessage, w.buf.Bytes())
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
