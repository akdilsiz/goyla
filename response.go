package http_client

import (
	"encoding/json"
	"reflect"
	"uuid"

	"github.com/vmihailenco/msgpack/v5"
)

// Response is the default JSON envelope returned by [Client].
// Success and Error describe the API result, not the HTTP status. Check the
// status separately, especially for replies without a body.
//
// Inspect the pointer fields directly to distinguish an omitted value from
// an explicit zero value. The getters provide defaults for absent fields.
type Response struct {
	// ID identifies the response. Local constructors generate a UUIDv4.
	ID *string `json:"id,omitempty" msgpack:"id,omitempty"`
	// Success reports application-level success. Missing values default to false.
	Success bool `json:"success,omitempty" msgpack:"success,omitempty"`
	// Message is a short description of the result.
	Message *string `json:"message,omitempty" msgpack:"message,omitempty"`
	// Data holds the payload or a destination set by [TypedClient.WithCustomResponse].
	Data *interface{} `json:"data,omitempty" msgpack:"data,omitempty"`
	// TotalCount is the total number of results reported by the server.
	TotalCount *uint64 `json:"total_count,omitempty" msgpack:"total_count,omitempty"`
	// Error indicates whether the API reported an error.
	Error *bool `json:"error,omitempty" msgpack:"error,omitempty"`
	// Errors maps field names to API validation messages.
	Errors *map[string]string `json:"errors,omitempty" msgpack:"errors,omitempty"`
	// Detail provides additional information about the result.
	Detail *string `json:"detail,omitempty" msgpack:"detail,omitempty"`
	// Raw marks a locally constructed raw response. It is not serialized.
	Raw       bool `json:"-" msgpack:"-"`
	msgPacked bool
}

// NewResponse creates a response with a random UUIDv4 identifier.
func NewResponse(success bool) *Response {
	return &Response{
		ID:      new(uuid.NewV4().String()),
		Success: success,
		Raw:     false,
	}
}

// NewRawResponse is like [NewResponse] but sets Raw to true. The flag does
// not change the HTTP decoder or the encoded JSON or MessagePack fields.
func NewRawResponse(success bool) *Response {
	return &Response{
		ID:      new(uuid.NewV4().String()),
		Success: success,
		Raw:     true,
	}
}

// MarshallJSON encodes the entire response envelope as JSON.
func (m *Response) MarshallJSON() ([]byte, error) {
	return json.Marshal(m)
}

// UnmarshallJSON decodes b into Data, not into the whole envelope.
// To read all response fields, use [json.Unmarshal] with a *Response.
func (m *Response) UnmarshallJSON(b []byte) error {
	return json.Unmarshal(b, &m.Data)
}

// MarshallMsgpack encodes the entire response envelope as MessagePack.
func (m *Response) MarshallMsgpack() ([]byte, error) {
	return msgpack.Marshal(m)
}

// UnmarshallMsgpack decodes one MessagePack payload into Data, not the
// entire envelope. An explicit non-nil pointer is decoded in place. Other
// values are replaced only after a successful decode.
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

// WithMsgPacked sets the local MessagePack flag and returns m. It does
// not switch the HTTP decoder. Use [Response.MarshallMsgpack] to encode m.
func (m *Response) WithMsgPacked() *Response {
	m.msgPacked = true

	return m
}

// GetID returns the response identifier, or an empty string if absent.
func (m *Response) GetID() string {
	if m.ID == nil {
		return ""
	}

	return *m.ID
}

// GetSuccess returns the application success flag, not an HTTP status check.
func (m *Response) GetSuccess() bool {
	return m.Success
}

// WithMessage sets Message and returns m.
func (m *Response) WithMessage(message string) *Response {
	m.Message = &message

	return m
}

// GetMessage returns Message, or an empty string if absent.
func (m *Response) GetMessage() string {
	if m.Message == nil {
		return ""
	}

	return *m.Message
}

// WithError sets Error to true and stores the supplied field errors without
// copying the map. It returns m and leaves Success unchanged.
func (m *Response) WithError(errors map[string]string) *Response {
	m.Error = new(true)
	m.Errors = &errors

	return m
}

// GetError returns the error flag, or false if absent.
func (m *Response) GetError() bool {
	if m.Error == nil {
		return false
	}

	return *m.Error
}

// GetErrors returns the stored field error map without copying it, or nil if absent.
func (m *Response) GetErrors() map[string]string {
	if m.Errors == nil {
		return nil
	}

	return *m.Errors
}

// WithTotalCount sets TotalCount and returns m.
func (m *Response) WithTotalCount(totalCount uint64) *Response {
	m.TotalCount = &totalCount

	return m
}

// GetTotalCount returns TotalCount, or zero if absent.
func (m *Response) GetTotalCount() uint64 {
	if m.TotalCount == nil {
		return 0
	}

	return *m.TotalCount
}

// WithDetail sets Detail and returns m.
func (m *Response) WithDetail(detail string) *Response {
	m.Detail = &detail

	return m
}

// GetDetail returns Detail, or an empty string if absent.
func (m *Response) GetDetail() string {
	if m.Detail == nil {
		return ""
	}

	return *m.Detail
}

// WithData stores data as the payload and returns m.
func (m *Response) WithData(data interface{}) *Response {
	m.Data = &data

	return m
}

// GetData returns the Data pointer as an interface, or nil if absent.
// Use [Response.GetDataFromPointer] to read the value it points to.
func (m *Response) GetData() interface{} {
	if m.Data == nil {
		return nil
	}

	return m.Data
}

// GetDataFromPointer dereferences Data once, or returns nil if absent.
// If the payload itself is a pointer, that pointer is returned unchanged.
func (m *Response) GetDataFromPointer() interface{} {
	if m.Data == nil {
		return nil
	}

	return *m.Data
}
