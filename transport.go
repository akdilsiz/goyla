package http_client

import (
	"bytes"
	"io"
	"os"

	"github.com/valyala/fasthttp"
)

const maxVerboseBody = 4096

type transport struct {
	verbose bool
}

func (r *transport) RoundTrip(hc *fasthttp.HostClient, req *fasthttp.Request, resp *fasthttp.Response) (bool, error) {
	// Reading Body here would consume streams and bypass their size limits.
	if !r.verbose || resp.StreamBody {
		retry, err := fasthttp.DefaultTransport.RoundTrip(hc, req, resp)
		if err != nil {
			// Return fasthttp's own retry decision so idempotent requests are retried on a
			// new connection after a stale pooled one fails. The error is logged by the caller.
			return retry, err
		}

		return retry, nil
	}

	retry, err := fasthttp.DefaultTransport.RoundTrip(hc, req, resp)
	if err != nil {
		// See the non-verbose path: keep fasthttp's retry decision, the caller logs the error.
		return retry, err
	}

	var byts []byte
	// Capped so verbose debugging cannot dump arbitrarily large (or sensitive) bodies.
	respBytes := resp.Body()
	if len(respBytes) > maxVerboseBody {
		respBytes = respBytes[:maxVerboseBody]
	}
	byts = append(byts, []byte("\n")...)
	byts = append(byts, respBytes...)
	byts = append(byts, []byte("\n")...)

	_, _ = io.Copy(os.Stderr, bytes.NewReader(byts))

	return retry, err
}
