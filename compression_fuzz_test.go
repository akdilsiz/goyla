//go:build compressionstress

package goyla

import (
	"bytes"
	"errors"
	"testing"

	"github.com/valyala/fasthttp"
)

// FuzzHTTPCompression checks the codec boundary without creating a server or
// a connection pool per input. Only bounded, locally generated bodies are used.
func FuzzHTTPCompression(f *testing.F) {
	codings := [...]Compression{CompressionGzip, CompressionDeflate, CompressionBrotli, CompressionZstd}
	for index := range codings {
		for mode := range uint8(5) {
			f.Add(uint8(index), mode, []byte("Merhaba Bilge\n"))
		}
	}
	f.Fuzz(func(t *testing.T, index, mode uint8, payload []byte) {
		if len(payload) == 0 || len(payload) > 64<<10 {
			return
		}
		coding := codings[int(index)%len(codings)]
		settings := formats{maxBytes: 128 << 10}
		if err := settings.configureCompression(Options{
			RequestCompression: coding, AcceptCompression: []Compression{coding},
		}); err != nil {
			t.Fatal(err)
		}
		var req fasthttp.Request
		req.SetBody(payload)
		if err := settings.prepareCompression(&req); err != nil {
			t.Fatal(err)
		}
		wire := req.Body()
		if len(wire) < 2 || string(req.Header.ContentEncoding()) != string(coding) {
			t.Fatal("missing encoding or compressed body")
		}
		label := string(coding)
		mode %= 5
		switch mode {
		case 1:
			wire = wire[:len(wire)/2]
		case 2:
			label = "unknown"
		case 3:
			label += ", gzip"
		case 4:
			settings.maxBytes = max(len(wire), len(payload)) - 1
		}
		var resp fasthttp.Response
		resp.SetBodyStream(bytes.NewReader(wire), -1)
		resp.Header.SetContentEncoding(label)
		got, err := settings.readBody(&resp)
		if closeErr := resp.CloseBodyStream(); closeErr != nil {
			t.Fatal(closeErr)
		}
		switch mode {
		case 0:
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("%s round trip: %d bytes, error %T", coding, len(payload), err)
			}
		case 1:
			if err == nil || got != nil {
				t.Fatal("incomplete stream returned a result")
			}
		case 2, 3:
			if !errors.Is(err, fasthttp.ErrContentEncodingUnsupported) || got != nil {
				t.Fatal("invalid content coding accepted")
			}
		case 4:
			if !errors.Is(err, fasthttp.ErrBodyTooLarge) || got != nil {
				t.Fatal("size limit not enforced")
			}
		}
	})
}
