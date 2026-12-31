package http_client

import (
	"encoding/json"
	"reflect"
	"uuid"

	"github.com/vmihailenco/msgpack/v5"
)

// Response ..
type Response struct {
	ID         *string            `json:"id,omitempty" msgpack:"id,omitempty"`
	Success    bool               `json:"success,omitempty" msgpack:"success,omitempty"`
	Message    *string            `json:"message,omitempty" msgpack:"message,omitempty"`
	Data       *interface{}       `json:"data,omitempty" msgpack:"data,omitempty"`
	TotalCount *uint64            `json:"total_count,omitempty" msgpack:"total_count,omitempty"`
	Error      *bool              `json:"error,omitempty" msgpack:"error,omitempty"`
	Errors     *map[string]string `json:"errors,omitempty" msgpack:"errors,omitempty"`
	Detail     *string            `json:"detail,omitempty" msgpack:"detail,omitempty"`
	Raw        bool               `json:"-" msgpack:"-"`
	msgPacked  bool
}

// NewResponse creates a response with a random UUIDv4 identifier.
func NewResponse(success bool) *Response {
	return &Response{
		ID:      new(uuid.NewV4().String()),
		Success: success,
		Raw:     false,
	}
}

// NewRawResponse creates a raw response with a random UUIDv4 identifier.
func NewRawResponse(success bool) *Response {
	return &Response{
		ID:      new(uuid.NewV4().String()),
		Success: success,
		Raw:     true,
	}
}

func (m *Response) MarshallJSON() ([]byte, error) {
	return json.Marshal(m)
}

func (m *Response) UnmarshallJSON(b []byte) error {
	return json.Unmarshal(b, &m.Data)
}

func (m *Response) MarshallMsgpack() ([]byte, error) {
	return msgpack.Marshal(m)
}

// UnmarshallMsgpack decodes a payload into Data, retaining explicit pointer targets.
func (m *Response) UnmarshallMsgpack(b []byte) error {
	if m.Data != nil {
		target := reflect.ValueOf(*m.Data)
		if target.Kind() == reflect.Pointer && !target.IsNil() {
			return msgpack.Unmarshal(b, &m.Data)
		}
	}

	// A previous decoded value is not an addressable decode target. Replace
	// it only after a successful decode, preserving MessagePack nil as nil.
	var data *any
	if err := msgpack.Unmarshal(b, &data); err != nil {
		return err
	}

	m.Data = data
	return nil
}

func (m *Response) WithMsgPacked() *Response {
	m.msgPacked = true

	return m
}

func (m *Response) GetID() string {
	if m.ID == nil {
		return ""
	}

	return *m.ID
}

func (m *Response) GetSuccess() bool {
	return m.Success
}

func (m *Response) WithMessage(message string) *Response {
	m.Message = &message

	return m
}

func (m *Response) GetMessage() string {
	if m.Message == nil {
		return ""
	}

	return *m.Message
}

func (m *Response) WithError(errors map[string]string) *Response {
	m.Error = new(true)
	m.Errors = &errors

	return m
}

func (m *Response) GetError() bool {
	if m.Error == nil {
		return false
	}

	return *m.Error
}

func (m *Response) GetErrors() map[string]string {
	if m.Errors == nil {
		return nil
	}

	return *m.Errors
}

func (m *Response) WithTotalCount(totalCount uint64) *Response {
	m.TotalCount = &totalCount

	return m
}

func (m *Response) GetTotalCount() uint64 {
	if m.TotalCount == nil {
		return 0
	}

	return *m.TotalCount
}

func (m *Response) WithDetail(detail string) *Response {
	m.Detail = &detail

	return m
}

func (m *Response) GetDetail() string {
	if m.Detail == nil {
		return ""
	}

	return *m.Detail
}

func (m *Response) WithData(data interface{}) *Response {
	m.Data = &data

	return m
}

func (m *Response) GetData() interface{} {
	if m.Data == nil {
		return nil
	}

	return m.Data
}

func (m *Response) GetDataFromPointer() interface{} {
	if m.Data == nil {
		return nil
	}

	return *m.Data
}
