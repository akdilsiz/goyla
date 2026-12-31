package http_client_test

import (
	"context"
	"fmt"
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
		_, _ = fmt.Fprint(w, `{"success":true,"data":{"name":"Ada"}}`)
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
	// Output: Ada
}

// ExampleNewClientWithResponse reads a custom envelope with no data field.
func ExampleNewClientWithResponse() {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"items":["Ada","Lin"],"next":"page-2"}`)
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
	// Output: [Ada Lin] page-2
}

// ExampleResponse_MarshallJSON encodes the envelope, including its metadata.
func ExampleResponse_MarshallJSON() {
	resp := &httpclient.Response{Success: true}
	resp.WithData([]string{"Ada", "Lin"}).WithTotalCount(2)

	body, err := resp.MarshallJSON()
	if err != nil {
		fmt.Println("Encoding failed")
		return
	}
	fmt.Println(string(body))
	// Output: {"success":true,"data":["Ada","Lin"],"total_count":2}
}
