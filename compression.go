package goyla

import (
	"bufio"
	"errors"
	"io"
	"strings"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zlib"
	"github.com/klauspost/compress/zstd"
	brotli "github.com/molecule-man/go-brrr"
	"github.com/valyala/fasthttp"
)

// Compression identifies an HTTP content coding, independent of the data format.
type Compression string

const (
	// CompressionGzip selects gzip.
	CompressionGzip Compression = "gzip"
	// CompressionDeflate selects HTTP deflate with a zlib wrapper.
	CompressionDeflate Compression = "deflate"
	// CompressionBrotli selects Brotli.
	CompressionBrotli Compression = "br"
	// CompressionZstd selects Zstandard.
	CompressionZstd Compression = "zstd"
)

// valid reports whether the coding has both an encoder and a decoder.
func (c Compression) valid() bool {
	switch c {
	case CompressionGzip, CompressionDeflate, CompressionBrotli, CompressionZstd:
		return true
	default:
		return false
	}
}

// configureCompression snapshots the caller's list as the exact header value.
func (f *formats) configureCompression(opts Options) error {
	if opts.RequestCompression != "" && !opts.RequestCompression.valid() {
		return errors.New("goyla: unsupported request compression")
	}
	f.requestCompression = opts.RequestCompression
	for _, coding := range opts.AcceptCompression {
		if !coding.valid() || f.acceptsCoding(coding) {
			return errors.New("goyla: unsupported or duplicate response compression")
		}
		if f.acceptEncoding != "" {
			f.acceptEncoding += ", "
		}
		f.acceptEncoding += string(coding)
	}
	return nil
}

// acceptsCoding matches a complete token, never a substring of another coding.
func (f formats) acceptsCoding(coding Compression) bool {
	for token := range strings.SplitSeq(f.acceptEncoding, ", ") {
		if token == string(coding) {
			return true
		}
	}
	return false
}

// prepareCompression runs once before transport retries, never on a WebSocket
// handshake. A caller-supplied encoding must not cause double compression.
func (f formats) prepareCompression(req *fasthttp.Request) error {
	if f.acceptEncoding != "" {
		if len(req.Header.Peek(fasthttp.HeaderAcceptEncoding)) != 0 {
			return errors.New("goyla: Accept-Encoding conflicts with AcceptCompression")
		}
		req.Header.Set(fasthttp.HeaderAcceptEncoding, f.acceptEncoding)
	}
	if f.requestCompression == "" || len(req.Body()) == 0 {
		return nil
	}
	if len(req.Header.ContentEncoding()) != 0 {
		return errors.New("goyla: Content-Encoding conflicts with RequestCompression")
	}
	// fasthttp reuses klauspost writers for gzip, zlib and zstd, and go-brrr for br.
	var encoded []byte
	switch f.requestCompression {
	case CompressionGzip:
		encoded = fasthttp.AppendGzipBytes(nil, req.Body())
	case CompressionDeflate:
		encoded = fasthttp.AppendDeflateBytes(nil, req.Body())
	case CompressionBrotli:
		encoded = fasthttp.AppendBrotliBytes(nil, req.Body())
	case CompressionZstd:
		encoded = fasthttp.AppendZstdBytes(nil, req.Body())
	}
	req.SetBodyRaw(encoded)
	req.Header.SetContentEncoding(string(f.requestCompression))
	return nil
}

// responseReader bounds input before decompression. The consumer independently
// limits the decoded bytes, including delimiters in a JSONL stream.
func (f formats) responseReader(resp *fasthttp.Response) (io.ReadCloser, error) {
	limit := f.responseLimit()
	if resp.Header.ContentLength() > limit {
		return nil, fasthttp.ErrBodyTooLarge
	}
	src := resp.BodyStream()
	if f.acceptEncoding == "" || resp.Header.ContentLength() == 0 {
		return io.NopCloser(src), nil
	}
	coding := Compression(strings.ToLower(strings.TrimSpace(string(resp.Header.ContentEncoding()))))
	if coding == "" || coding == "identity" {
		return io.NopCloser(src), nil
	}
	if !f.acceptsCoding(coding) {
		return nil, fasthttp.ErrContentEncodingUnsupported
	}

	wire := &io.LimitedReader{R: src, N: int64(limit) + 1}
	input := bufio.NewReader(wire)
	var decoder io.ReadCloser
	var err error
	switch coding {
	case CompressionGzip:
		decoder, err = gzip.NewReader(input)
	case CompressionDeflate:
		decoder, err = zlib.NewReader(input)
	case CompressionBrotli:
		decoder, err = brotli.NewReaderOptions(input, brotli.ReaderOptions{MaxDecodedBytes: uint64(limit)})
	case CompressionZstd:
		// Small messages may still use an 8 MiB window. Decode synchronously so
		// stopping a callback cannot leave a worker blocked on the next frame.
		var zr *zstd.Decoder
		zr, err = zstd.NewReader(input, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(max(limit, 8<<20))))
		if err == nil {
			decoder = zr.IOReadCloser()
		}
	}
	if err != nil {
		if wire.N == 0 {
			return nil, fasthttp.ErrBodyTooLarge
		}
		return nil, err
	}
	return &compressedBody{ReadCloser: decoder, input: input, wire: wire}, nil
}

// compressedBody retains the wire reader to catch excessive input even when a
// decoder reads ahead or finishes before the HTTP body ends.
type compressedBody struct {
	io.ReadCloser
	input *bufio.Reader
	wire  *io.LimitedReader
}

// Read verifies the end of the encoded body and normalizes codec size errors.
func (b *compressedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		if _, tail := b.input.Peek(1); tail == nil {
			err = errors.New("goyla: trailing compressed data")
		} else {
			err = tail
		}
	}
	if b.wire.N == 0 || errors.Is(err, brotli.ErrDecodedSizeLimit) {
		return 0, fasthttp.ErrBodyTooLarge
	}
	if errors.Is(err, zstd.ErrWindowSizeExceeded) || errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return 0, fasthttp.ErrBodyTooLarge
	}
	return n, err
}
