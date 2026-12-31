package http_client

import "time"

// Version identifies the library in request headers and logger scopes.
const Version = "0.1.0"

const (
	clientName   = "go-http-client"
	clientHeader = "Client"
)

// Default fasthttp client limits. A zero Options field keeps these values.
const (
	DefaultReadTimeout         = 15 * time.Second
	DefaultWriteTimeout        = 15 * time.Second
	DefaultMaxConnWaitTimeout  = 15 * time.Second
	DefaultMaxConnDuration     = 15 * time.Second
	DefaultMaxIdleConnDuration = 15 * time.Second
)
