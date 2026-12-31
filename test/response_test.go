package test

import (
	"testing"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
)

// TestResponse_UUIDv4 checks the canonical ID format from both constructors.
func TestResponse_UUIDv4(t *testing.T) {
	const pattern = `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`

	assert.Regexp(t, pattern, http_client.NewResponse(true).GetID())
	assert.Regexp(t, pattern, http_client.NewRawResponse(false).GetID())
}
