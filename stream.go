package goyla

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/valyala/fasthttp"
)

// StreamJSONL sends a GET and delivers one decoded JSON value per line to
// yield in order. The record type E is independent of the client's model T.
// Non-2xx responses, invalid records, limit violations and callback errors
// stop delivery. Records already delivered are not rolled back or replayed.
// A callback doing blocking work must observe ctx itself.
func StreamJSONL[E, T any](ctx context.Context, c TypedClient[T], path string, yield func(E) error) error {
	base, ok := c.(*client[T])
	if !ok || base == nil || yield == nil {
		return errors.New("http_client: JSONL streaming requires a package client and a callback")
	}
	if err := base.ctx.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Both the caller and the client own the lifetime of this stream.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(base.ctx, func() { cancel(base.ctx.Err()) })
	defer stop()

	stream := base.copy()
	stream.ctx = ctx
	if stream.pool == nil {
		// HTTP/1 cancellation closes its socket. HTTP/2 and HTTP/3 cancel
		// only the request stream and must keep sibling streams alive.
		stream.ownClient()
		stream.bindStreamDial(ctx)
	}
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	if _, err := stream.prepareRequest(req, fasthttp.MethodGet, path); err != nil {
		return err
	}
	req.Header.Set(fasthttp.HeaderAccept, FormatJSONL.mediaType())
	if stream.pool == nil {
		req.SetConnectionClose()
	}
	resp.StreamBody = true

	err := stream.do(req, resp)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if err != nil {
		return err
	}
	if status := resp.StatusCode(); status < fasthttp.StatusOK || status >= fasthttp.StatusMultipleChoices {
		return fmt.Errorf("http_client: JSONL stream returned HTTP %d", status)
	}
	if !resp.IsBodyStream() || resp.Header.ContentLength() == 0 {
		return nil
	}
	cs, err := FormatJSONL.responseCharset(resp.Header.ContentType(), stream.formats.in)
	if err != nil {
		return err
	}
	reader, err := stream.formats.responseReader(resp)
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return err
	}
	limit := stream.formats.responseLimit()
	err = readJSONL(reader, limit, stream.formats.lineLimit(), cs, func(line []byte) error {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		if err := base.ctx.Err(); err != nil {
			return err
		}
		var item E
		if err := json.Unmarshal(line, &item); err != nil {
			return err
		}
		return yield(item)
	})
	if closeErr := reader.Close(); err == nil {
		err = closeErr
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if clientErr := base.ctx.Err(); clientErr != nil {
		return clientErr
	}
	return err
}

// bindStreamDial interrupts network reads even before headers arrive. The
// connection belongs only to this stream and cannot be reused by a sibling.
func (r *client[T]) bindStreamDial(ctx context.Context) {
	dial, timed := r.client.Dial, r.client.DialTimeout
	if r.proxy != nil {
		timed = r.proxyDial(ctx)
	}
	r.client.DialTimeout = func(addr string, timeout time.Duration) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var conn net.Conn
		var err error
		switch {
		case timed != nil:
			conn, err = timed(addr, timeout)
		case dial != nil:
			conn, err = dial(addr)
		default:
			addr = fasthttp.AddMissingPort(addr, r._url.Scheme == "https")
			conn, err = fasthttp.DialTimeout(addr, positiveOr(timeout, fasthttp.DefaultDialTimeout))
		}
		if err != nil {
			return nil, err
		}
		context.AfterFunc(ctx, func() {
			// Closing an already released connection is harmless.
			_ = conn.Close()
		})
		return conn, nil
	}
}
