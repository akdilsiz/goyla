package test

import (
	"testing"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestResponse_UUIDv4 checks the canonical ID format from both constructors.
func TestResponse_UUIDv4(t *testing.T) {
	const pattern = `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`

	assert.Regexp(t, pattern, http_client.NewResponse(true).GetID())
	assert.Regexp(t, pattern, http_client.NewRawResponse(false).GetID())
}

// TestResponseDefaults checks the absence of optional metadata on an empty reply.
func TestResponseDefaults(t *testing.T) {
	var r http_client.Response
	assert.Empty(t, r.GetID())
	assert.False(t, r.GetSuccess())
	assert.Empty(t, r.GetMessage())
	assert.False(t, r.GetError())
	assert.Nil(t, r.GetErrors())
	assert.Zero(t, r.GetTotalCount())
	assert.Empty(t, r.GetDetail())
	assert.Nil(t, r.GetData())
	assert.Nil(t, r.GetDataFromPointer())

	body, err := r.MarshallJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(body))
}

// TestResponseEnvelope checks the wire keys, optional values and raw flag exclusion.
func TestResponseEnvelope(t *testing.T) {
	fields := map[string]string{"name": "required"}
	r := http_client.NewRawResponse(false)
	r.ID = new("example")
	r.WithMessage("invalid").WithError(fields).WithTotalCount(2).
		WithDetail("check input").WithData("payload").WithMsgPacked()

	assert.True(t, r.Raw)
	assert.Equal(t, "invalid", r.GetMessage())
	assert.True(t, r.GetError())
	assert.Equal(t, fields, r.GetErrors())
	assert.Equal(t, uint64(2), r.GetTotalCount())
	assert.Equal(t, "check input", r.GetDetail())
	assert.Same(t, r.Data, r.GetData())
	assert.Equal(t, "payload", r.GetDataFromPointer())

	body, err := r.MarshallJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"id":"example","message":"invalid","error":true,"errors":{"name":"required"},
		"total_count":2,"detail":"check input","data":"payload"}`, string(body))

	packed, err := r.MarshallMsgpack()
	require.NoError(t, err)
	var decoded http_client.Response
	require.NoError(t, decoded.UnmarshallMsgpack(packed))
	assert.Equal(t, map[string]any{
		"id": "example", "message": "invalid", "error": true,
		"errors": map[string]any{"name": "required"}, "total_count": uint64(2),
		"detail": "check input", "data": "payload",
	}, decoded.GetDataFromPointer())
}

// TestResponseDecodeData verifies independent wire fixtures and malformed inputs.
func TestResponseDecodeData(t *testing.T) {
	for _, tc := range []struct {
		name           string
		decode         func(*http_client.Response, []byte) error
		valid, invalid []byte
	}{
		{"JSON", (*http_client.Response).UnmarshallJSON, []byte(`{"name":"Ada"}`), []byte(`{`)},
		// MessagePack fixmap with two fixstr values; 0xc1 is reserved.
		{"MessagePack", (*http_client.Response).UnmarshallMsgpack, []byte("\x81\xa4name\xa3Ada"), []byte{0xc1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := http_client.NewResponse(true).WithMessage("unchanged")
			require.NoError(t, tc.decode(r, tc.valid))
			assert.Equal(t, map[string]any{"name": "Ada"}, r.GetDataFromPointer())
			assert.True(t, r.GetSuccess())
			assert.Equal(t, "unchanged", r.GetMessage())
			assert.Error(t, tc.decode(new(http_client.Response), tc.invalid))
		})
	}
}

// TestResponseMsgpackReuse must report a malformed second payload rather than panic.
func TestResponseMsgpackReuse(t *testing.T) {
	r := http_client.NewResponse(true).WithMessage("unchanged")
	require.NoError(t, r.UnmarshallMsgpack([]byte("\x81\xa4name\xa3Ada")))
	assert.Equal(t, map[string]any{"name": "Ada"}, r.GetDataFromPointer())
	require.Error(t, r.UnmarshallMsgpack([]byte{0xc1}))
	assert.Equal(t, map[string]any{"name": "Ada"}, r.GetDataFromPointer())
	assert.Equal(t, "unchanged", r.GetMessage())

	require.NoError(t, r.UnmarshallMsgpack([]byte("\x81\xa4city\xa4Oslo")))
	assert.Equal(t, map[string]any{"city": "Oslo"}, r.GetDataFromPointer())
	require.NoError(t, r.UnmarshallMsgpack([]byte("\xa2OK")))
	assert.Equal(t, "OK", r.GetDataFromPointer())
	require.NoError(t, r.UnmarshallMsgpack([]byte{0xc0}))
	assert.Nil(t, r.Data)
}

// TestResponseMsgpackTarget keeps the caller's pointer across successive replies.
func TestResponseMsgpackTarget(t *testing.T) {
	var target struct {
		Name string `msgpack:"name"`
	}
	r := http_client.NewResponse(true).WithData(&target)
	require.NoError(t, r.UnmarshallMsgpack([]byte("\x81\xa4name\xa3Ada")))
	assert.Equal(t, "Ada", target.Name)
	require.NoError(t, r.UnmarshallMsgpack([]byte("\x81\xa4name\xa3Lin")))
	assert.Equal(t, "Lin", target.Name)
	assert.Same(t, &target, r.GetDataFromPointer())
}
