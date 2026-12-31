package http_client_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"

	httpclient "github.com/akdilsiz/go-http-client"
)

// quietLogger discards events so the examples print only their results.
type quietLogger struct{}

func (quietLogger) Info(string, string, ...any)  {}
func (quietLogger) Warn(string, string, ...any)  {}
func (quietLogger) Error(string, string, ...any) {}

// ExampleNewClient decodes the data field while keeping the default envelope.
func ExampleNewClient() {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"success":true,"data":{"name":"Hakan"}}`)
	}))
	defer server.Close()

	client, err := httpclient.NewClient(context.Background(), quietLogger{}, false, server.URL)
	if err != nil {
		fmt.Println("Could not create client")
		return
	}

	var user struct {
		Name string `json:"name"`
	}
	resp, status, err := client.Copy().WithCustomResponse(&user).Get("/users/42")
	if err != nil {
		fmt.Println("Request failed")
		return
	}
	if status != http.StatusOK || !resp.GetSuccess() {
		fmt.Println("Unexpected response:", status)
		return
	}
	fmt.Println(user.Name)
	// Output: Hakan
}

// ExampleNewClientWithResponse reads a custom envelope with no data field.
func ExampleNewClientWithResponse() {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"items":["Hakan","Batuhan"],"next":"page-2"}`)
	}))
	defer server.Close()

	type Page struct {
		Items []string `json:"items"`
		Next  string   `json:"next"`
	}
	client, err := httpclient.NewClientWithResponse[Page](
		context.Background(), quietLogger{}, false, server.URL, httpclient.Options{},
	)
	if err != nil {
		fmt.Println("Could not create client")
		return
	}

	page, status, err := client.Get("/users")
	if err != nil {
		fmt.Println("Request failed")
		return
	}
	if status != http.StatusOK {
		fmt.Println("Unexpected response:", status)
		return
	}
	fmt.Println(page.Items, page.Next)
	// Output: [Hakan Batuhan] page-2
}

// ExampleResponse_MarshallJSON encodes the envelope, including its metadata.
func ExampleResponse_MarshallJSON() {
	resp := &httpclient.Response{Success: true}
	resp.WithData([]string{"Bilge", "Alp"}).WithTotalCount(2)

	body, err := resp.MarshallJSON()
	if err != nil {
		fmt.Println("Encoding failed")
		return
	}
	fmt.Println(string(body))
	// Output: {"success":true,"data":["Bilge","Alp"],"total_count":2}
}

// ExampleWithResponseFormat reads XML on one copy of an otherwise JSON client.
func ExampleWithResponseFormat() {
	const contentType = "Content-Type"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(contentType, "application/xml")
		_, _ = fmt.Fprint(w, `<book id="7"><title>Alphan</title></book>`)
	}))
	defer server.Close()

	type Book struct {
		ID    int    `xml:"id,attr"`
		Title string `xml:"title"`
	}
	base, err := httpclient.NewClientWithResponse[Book](context.Background(), quietLogger{}, false, server.URL, httpclient.Options{})
	if err != nil {
		fmt.Println("Could not create client")
		return
	}
	client, err := httpclient.WithResponseFormat(base, httpclient.FormatXML)
	if err != nil {
		fmt.Println("Invalid format")
		return
	}
	book, status, err := client.Get("/books/7")
	if err != nil || status != http.StatusOK {
		fmt.Println("Request failed")
		return
	}
	fmt.Println(book.ID, book.Title)
	// Output: 7 Alphan
}

// ExampleStreamJSONL processes each record without building a result slice.
func ExampleStreamJSONL() {
	const contentType = "Content-Type"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(contentType, "application/x-ndjson")
		_, _ = fmt.Fprintln(w, `{"id":1}`)
		_, _ = fmt.Fprintln(w, `{"id":2}`)
	}))
	defer server.Close()

	ctx := context.Background()
	client, err := httpclient.NewClient(ctx, quietLogger{}, false, server.URL)
	if err != nil {
		fmt.Println("Could not create client")
		return
	}
	type Event struct {
		ID int `json:"id"`
	}
	err = httpclient.StreamJSONL(ctx, client, "/events", func(event Event) error {
		fmt.Println(event.ID)
		return nil
	})
	if err != nil {
		fmt.Println("Stream failed")
	}
	// Output:
	// 1
	// 2
}

// ExampleWithRequestCharset sends Unicode as ASCII escapes without losing text.
func ExampleWithRequestCharset() {
	const contentType = "Content-Type"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(contentType, r.Header.Get(contentType))
		_, _ = io.Copy(w, r.Body)
	}))
	defer server.Close()

	base, err := httpclient.NewClientWithResponse[string](context.Background(), quietLogger{}, false,
		server.URL, httpclient.Options{RequestFormat: httpclient.FormatJSON})
	if err != nil {
		fmt.Println("Could not create client")
		return
	}
	client, err := httpclient.WithRequestCharset(base, "US-ASCII")
	if err != nil {
		fmt.Println("Invalid charset")
		return
	}
	text, status, err := client.Post("/echo", "中文 日本語 😀")
	if err != nil || status != http.StatusOK {
		fmt.Println("Request failed")
		return
	}
	fmt.Println(*text)
	// Output: 中文 日本語 😀
}
