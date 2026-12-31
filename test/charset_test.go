package test

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/akdilsiz/go-http-client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCharsetVectors compares both directions with bytes from independent codecs.
func TestCharsetVectors(t *testing.T) {
	for _, tc := range []struct{ label, canonical, text, wire string }{
		{"GB18030", "gb18030", "中文𠀀", "d6d0cec495328236"},
		{"GBK", "gbk", "中文", "d6d0cec4"},
		{"Big5", "big5", "繁體", "c163c5e9"},
		{"SJIS", "shift_jis", "日本語表", "93fa967b8cea955c"},
		{"EUC-JP", "euc-jp", "日本語", "c6fccbdcb8ec"},
		{"ISO-2022-JP", "iso-2022-jp", "日本語", "1b2442467c4b5c386c1b2842"},
		{"EUC-KR", "euc-kr", "한국어", "c7d1b1b9beee"},
		{"latin5", "iso-8859-9", "İğış", "ddf0fdfe"},
		{"cp1254", "windows-1254", "İğış€", "ddf0fdfe80"},
		{"windows-1252", "windows-1252", "café€", "636166e980"},
		{"windows-1251", "windows-1251", "Привет", "cff0e8e2e5f2"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			payload, err := hex.DecodeString(tc.wire)
			require.NoError(t, err)
			wire := []byte(`"` + string(payload) + `"`)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				media, params, err := mime.ParseMediaType(r.Header.Get(contentHeader))
				assert.NoError(t, err)
				assert.Equal(t, jsonType, media)
				assert.Equal(t, tc.canonical, params["charset"])
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, wire, body)
				w.Header().Set(contentHeader, `application/json; charset="`+tc.canonical+`"`)
				_, _ = w.Write(wire)
			}))
			t.Cleanup(srv.Close)
			c, err := http_client.NewClientWithResponse[string](t.Context(), testLogger{}, false, srv.URL, http_client.Options{
				RequestFormat: http_client.FormatJSON, ResponseFormat: http_client.FormatJSON, RequestCharset: tc.label,
			})
			require.NoError(t, err)
			got, status, err := c.Copy().Post("/", tc.text)
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, &tc.text, got)
		})
	}
}

// TestASCIIUnicode checks Unicode scalar references, surrogate pairs and literal escapes.
func TestASCIIUnicode(t *testing.T) {
	const text = "İstanbul 中文 日本語 한글 العربية हिन्दी e\u0301 😀𠀀 \\u4E00"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, -1, bytes.IndexFunc(body, func(r rune) bool { return r > 127 }))
		ct := r.Header.Get(contentHeader)
		assert.Contains(t, ct, "charset=us-ascii")
		if r.URL.Path == "/xml" {
			assert.Contains(t, string(body), "&#x1F600;")
		} else {
			assert.Contains(t, string(body), `\uD83D\uDE00`)
			assert.Contains(t, string(body), `\uD840\uDC00`)
		}
		w.Header().Set(contentHeader, ct)
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClientWithResponse[book](t.Context(), testLogger{}, false, srv.URL, http_client.Options{RequestFormat: http_client.FormatJSON, ResponseFormat: http_client.FormatJSON})
	require.NoError(t, err)
	ascii, err := http_client.WithCharset(base, "ASCII")
	require.NoError(t, err)
	got, _, err := ascii.Post("/json", book{Title: text})
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, text, got.Title)
	x, err := http_client.WithFormat(ascii, http_client.FormatXML)
	require.NoError(t, err)
	got, _, err = x.Post("/xml", book{Title: text})
	require.NoError(t, err)
	assert.Equal(t, text, got.Title)
	lines, err := http_client.NewClientWithResponse[[]string](t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		RequestFormat: http_client.FormatJSONL, ResponseFormat: http_client.FormatJSONL, RequestCharset: "us-ascii",
	})
	require.NoError(t, err)
	items, _, err := lines.Post("/lines", []string{text, text})
	require.NoError(t, err)
	assert.Equal(t, &[]string{text, text}, items)
}

// TestUTF16 checks both byte orders and BOM recognition without text guessing.
func TestUTF16(t *testing.T) {
	for _, tc := range []struct{ name, header, wire, want string }{
		{"little endian", "utf-16le", "2200604f7d593dd800de2200", "你好😀"},
		{"little BOM", "", "fffe2200604f7d593dd800de2200", "你好😀"},
		{"big BOM", "utf-16", "feff002267714eac0022", "東京"},
		{"UTF-8 BOM", "", "efbbbf22e4b8ad22", "中"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := hex.DecodeString(tc.wire)
			require.NoError(t, err)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ct := jsonType
				if tc.header != "" {
					ct += "; charset=" + tc.header
					body, err := io.ReadAll(r.Body)
					assert.NoError(t, err)
					assert.Equal(t, wire, body)
				}
				w.Header().Set(contentHeader, ct)
				_, _ = w.Write(wire)
			}))
			t.Cleanup(srv.Close)
			c, err := http_client.NewClientWithResponse[string](t.Context(), testLogger{}, false, srv.URL, http_client.Options{RequestFormat: http_client.FormatJSON, RequestCharset: tc.header})
			require.NoError(t, err)
			got, _, err := c.Post("/", tc.want)
			require.NoError(t, err)
			assert.Equal(t, &tc.want, got)
		})
	}
}

// TestXMLCharset verifies declaration-only decoding and prevents double conversion.
func TestXMLCharset(t *testing.T) {
	const wire = `<?xml version="1.0" encoding="shift_jis"?>` + "\n" + `<book id="1"><title>` + "\x93\xfa\x96\x7b\x8c\xea" + `</title></book>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ct := xmlType
		if r.URL.Path == "/header" {
			ct += "; charset=Shift_JIS"
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, wire, string(body))
		}
		w.Header().Set(contentHeader, ct)
		_, _ = io.WriteString(w, wire)
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClientWithResponse[book](t.Context(), testLogger{}, false, srv.URL, http_client.Options{RequestFormat: http_client.FormatXML, ResponseFormat: http_client.FormatXML})
	require.NoError(t, err)
	c, err := http_client.WithRequestCharset(base, "shift-jis")
	require.NoError(t, err)
	got, _, err := c.Post("/header", book{ID: 1, Title: "日本語"})
	require.NoError(t, err)
	assert.Equal(t, "日本語", got.Title)
	got, _, err = base.Get("/declaration")
	require.NoError(t, err)
	assert.Equal(t, "日本語", got.Title)
}

// TestCharsetStream splits a multibyte character across HTTP chunks. The line
// limit is four wire bytes, less than the UTF-8 representation of the record.
func TestCharsetStream(t *testing.T) {
	const wire = "\"\x95\x5c\"\r\n\"\x93\xfa\""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(contentHeader, jsonlType+"; charset=shift_jis")
		if r.Method == http.MethodPost {
			data, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, strings.ReplaceAll(wire, "\r\n", "\n")+"\n", string(data))
		}
		_, _ = io.WriteString(w, wire[:2])
		assert.NoError(t, http.NewResponseController(w).Flush())
		_, _ = io.WriteString(w, wire[2:])
	}))
	t.Cleanup(srv.Close)
	c, err := http_client.NewClientWithResponse[[]string](t.Context(), testLogger{}, false, srv.URL, http_client.Options{
		RequestFormat: http_client.FormatJSONL, ResponseFormat: http_client.FormatJSONL, RequestCharset: "shift_jis",
		MaxJSONLLineBytes: 4, MaxResponseBytes: len(wire),
	})
	require.NoError(t, err)
	want := []string{"表", "日"}
	items, _, err := c.Post("/", want)
	require.NoError(t, err)
	assert.Equal(t, &want, items)
	var got []string
	err = http_client.StreamJSONL(t.Context(), c, "/", func(s string) error { got = append(got, s); return nil })
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

// TestCharsetValidation rejects invalid labels and incompatible binary and record formats.
func TestCharsetValidation(t *testing.T) {
	for _, opts := range []http_client.Options{
		{RequestCharset: "not-a-codec"}, {ResponseCharset: "UTF-32"},
		{RequestCharset: "utf-8\r\nX-Test: bad"},
		{RequestFormat: http_client.FormatBinary, RequestCharset: "utf-8"},
		{ResponseFormat: http_client.FormatBinary, ResponseCharset: "ASCII"},
		{ResponseFormat: http_client.FormatJSONL, ResponseCharset: "utf-16le"},
		{RequestFormat: http_client.FormatJSONL, RequestCharset: "utf-16"},
	} {
		c, err := http_client.NewClientWithResponse[[]byte](t.Context(), testLogger{}, false, "http://127.0.0.1", opts)
		assert.Error(t, err)
		assert.Nil(t, c)
	}
	base, err := http_client.NewClient(t.Context(), testLogger{}, false, "http://127.0.0.1")
	require.NoError(t, err)
	_, err = http_client.WithCharset[book](nil, "ASCII")
	assert.Error(t, err)
	_, err = http_client.WithRequestCharset(base, "unknown")
	assert.Error(t, err)
	_, err = http_client.WithResponseCharset(base, "unknown")
	assert.Error(t, err)
	lines, err := http_client.WithRequestFormat(base, http_client.FormatJSONL)
	require.NoError(t, err)
	_, err = http_client.WithRequestCharset(lines, "utf-16be")
	assert.Error(t, err)
}

// TestCharsetCopy keeps pre-encoded input intact and localizes decoding overrides.
func TestCharsetCopy(t *testing.T) {
	const payload = "\"\xdd\xf0\xfd\xfe\x80\""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(contentHeader, jsonType)
		if r.URL.Path == "/legacy" {
			assert.Equal(t, "application/json; charset=windows-1254", r.Header.Get(contentHeader))
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, payload, string(body))
			_, _ = io.WriteString(w, payload)
			return
		}
		assert.Equal(t, "application/json; charset=utf-8", r.Header.Get(contentHeader))
		_, _ = io.WriteString(w, `"日本語 中文 한글 مرحبا İ 😀"`)
	}))
	t.Cleanup(srv.Close)
	base, err := http_client.NewClientWithResponse[string](t.Context(), testLogger{}, false, srv.URL, http_client.Options{})
	require.NoError(t, err)
	legacy, err := http_client.WithCharset(base, "cp1254")
	require.NoError(t, err)
	got, _, err := legacy.Copy().JSON().Post("/legacy", []byte(payload))
	require.NoError(t, err)
	assert.Equal(t, "İğış€", *got)
	reset, err := http_client.WithResponseCharset(legacy, "")
	require.NoError(t, err)
	reset, err = http_client.WithRequestCharset(reset, "utf8")
	require.NoError(t, err)
	for _, c := range []http_client.TypedClient[string]{base, reset} {
		got, _, err = c.JSON().Get("/unicode")
		require.NoError(t, err)
		assert.Equal(t, "日本語 中文 한글 مرحبا İ 😀", *got)
	}
}

// TestCharsetRejectsLossyText checks decoding failures without leaking partial models.
func TestCharsetRejectsLossyText(t *testing.T) {
	for _, tc := range []struct{ name, header, encoding, body string }{
		{"unknown", "application/json; charset=unknown", "", `"a"`},
		{"conflict", "application/json; charset=GBK", "utf-8", `"a"`},
		{"bad UTF-8", "application/json; charset=utf8", "", "\"\xff\""},
		{"bad ASCII", "application/json; charset=ascii", "", `"中"`},
		{"truncated Shift JIS", "application/json; charset=Shift_JIS", "", "\"\x93\""},
		{"bad UTF-16", "application/json; charset=utf-16le", "", "\x22\x00\x00\xd8\x22\x00"},
		{"BOM conflict", "application/json; charset=utf-8", "", "\xff\xfe\x22\x00\x22\x00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(contentHeader, tc.header)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)
			c, err := http_client.NewClientWithResponse[string](t.Context(), testLogger{}, false, srv.URL, http_client.Options{ResponseCharset: tc.encoding})
			require.NoError(t, err)
			got, status, err := c.Get("/")
			assert.Error(t, err)
			assert.Nil(t, got)
			assert.Equal(t, -1, status)
		})
	}
}

// TestUnrepresentableRequest ensures failures occur before sending any data.
func TestUnrepresentableRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) { t.Error("unexpected dispatch") }))
	t.Cleanup(srv.Close)
	c, err := http_client.NewClientWithOptions(t.Context(), testLogger{}, false, srv.URL, http_client.Options{RequestFormat: http_client.FormatJSON, RequestCharset: "ISO-8859-1"})
	require.NoError(t, err)
	_, _, err = c.Post("/", "東京")
	assert.Error(t, err)
	lines, err := http_client.WithRequestFormat(c, http_client.FormatJSONL)
	require.NoError(t, err)
	_, _, err = lines.Post("/", []string{"one", "中文"})
	assert.ErrorContains(t, err, "line 2")
	x, err := http_client.WithRequestFormat(c, http_client.FormatXML)
	require.NoError(t, err)
	x, err = http_client.WithRequestCharset(x, "ascii")
	require.NoError(t, err)
	type document struct {
		Title string `xml:"标题"`
	}
	_, _, err = x.Post("/", document{Title: "abc"})
	assert.Error(t, err)
}

// TestXMLDeclarationErrors checks that the HTTP and in-document encodings agree.
func TestXMLDeclarationErrors(t *testing.T) {
	for _, fixture := range []struct{ header, decl string }{
		{xmlType, "unknown"}, {"application/xml; charset=utf-8", "windows-1254"},
		{"application/xml; charset=gbk", "UTF-8"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set(contentHeader, fixture.header)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="`+fixture.decl+`"?><book/>`)
		}))
		t.Cleanup(srv.Close)
		c, err := http_client.NewClientWithResponse[book](t.Context(), testLogger{}, false, srv.URL, http_client.Options{ResponseFormat: http_client.FormatXML})
		require.NoError(t, err)
		_, _, err = c.Get("/")
		assert.Error(t, err)
	}
}

// TestUnicodeStream splits a four-byte Han character and requires the first
// Unicode record to arrive before the server can finish its response.
func TestUnicodeStream(t *testing.T) {
	first := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(contentHeader, jsonlType+"; charset=UTF-8")
		_, _ = io.WriteString(w, "\"\xf0\xa0")
		assert.NoError(t, http.NewResponseController(w).Flush())
		_, _ = io.WriteString(w, "\x80\x80東京😀\"\n")
		assert.NoError(t, http.NewResponseController(w).Flush())
		select {
		case <-first:
			_, _ = io.WriteString(w, "\"臺灣 한국어 İğış\"\n")
		case <-r.Context().Done():
			return
		}
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	base, err := http_client.NewClient(ctx, testLogger{}, false, srv.URL)
	require.NoError(t, err)
	var got []string
	err = http_client.StreamJSONL(ctx, base, "/", func(s string) error {
		got = append(got, s)
		if len(got) == 1 {
			close(first)
		}
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"𠀀東京😀", "臺灣 한국어 İğış"}, got)
}
