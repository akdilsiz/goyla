package http_client

import (
	"fmt"

	"github.com/valyala/fasthttp"
)

type transport struct {
	verbose bool
	logger  Logger
}

// RoundTrip preserves fasthttp's retry decision. Diagnostics must neither
// consume streaming responses nor expose buffered payloads or request URLs.
func (r *transport) RoundTrip(hc *fasthttp.HostClient, req *fasthttp.Request, resp *fasthttp.Response) (bool, error) {
	retry, err := fasthttp.DefaultTransport.RoundTrip(hc, req, resp)
	if err != nil {
		return retry, err
	}
	if r.verbose && !resp.StreamBody {
		r.logger.Info("http_client", "RoundTrip", fmt.Sprintf("%s status=%d bytes=%d",
			req.Header.Method(), resp.StatusCode(), len(resp.Body())))
	}
	return retry, nil
}
