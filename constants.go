package http_client

import "time"

// Version identifies the library in request headers and logger scopes.
const Version = "0.2.0"

const (
	clientName   = "go-http-client"
	clientHeader = "Client"
)

// Default limits apply when the corresponding [Options] duration is not positive.
const (
	// DefaultReadTimeout limits the time to read a response.
	DefaultReadTimeout = 15 * time.Second
	// DefaultWriteTimeout limits the time to write a request.
	DefaultWriteTimeout = 15 * time.Second
	// DefaultMaxConnWaitTimeout limits the wait for a free connection.
	DefaultMaxConnWaitTimeout = 15 * time.Second
	// DefaultMaxConnDuration limits connection age on reuse.
	DefaultMaxConnDuration = 15 * time.Second
	// DefaultMaxIdleConnDuration limits how long an idle connection is kept.
	DefaultMaxIdleConnDuration = 15 * time.Second
)
