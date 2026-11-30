package delivery

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

func TestDeliverSuccess(t *testing.T) {
	expectedPayload := `{"message":"hello"}`
	expectedIdempotencyKey := "test-key"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected method POST, got %s", r.Method)
		}

		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected Content-Type: %s", r.Header.Get("Content-Type"))
		}

		if r.Header.Get("Idempotency-Key") != expectedIdempotencyKey {
			t.Errorf("unexpected Idempotency-Key: %s", r.Header.Get("Idempotency-Key"))
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("failed to read request body: %v", err)
		}

		if string(body) != expectedPayload {
			t.Errorf("expected payload %s, got %s", expectedPayload, string(body))
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := server.Client()
	delivery := newHTTPDeliveryWithClient(client)

	job := &jobpkg.Job{
		TargetURL:      server.URL,
		Payload:        []byte(expectedPayload),
		IdempotencyKey: expectedIdempotencyKey,
	}

	err := delivery.Deliver(context.Background(), job)
	if err != nil {
		t.Fatalf("expected successful delivery, got error: %v", err)
	}
}

func TestDeliverFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	delivery := newHTTPDeliveryWithClient(server.Client())

	job := &jobpkg.Job{
		TargetURL:      server.URL,
		Payload:        []byte(`{"message":"hello"}`),
		IdempotencyKey: "test-key",
	}

	err := delivery.Deliver(context.Background(), job)
	if err == nil {
		t.Fatal("expected delivery error, got nil")
	}
}

func TestDeliverNetworkError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	serverURL := server.URL
	server.Close()

	delivery := newHTTPDeliveryWithClient(http.DefaultClient)

	job := &jobpkg.Job{
		TargetURL:      serverURL,
		Payload:        []byte(`{"message":"hello"}`),
		IdempotencyKey: "test-key",
	}

	err := delivery.Deliver(context.Background(), job)
	if err == nil {
		t.Fatal("expected network error, got nil")
	}
}

func TestDeliverInvalidURL(t *testing.T) {
	delivery := newHTTPDeliveryWithClient(http.DefaultClient)

	job := &jobpkg.Job{
		TargetURL:      ":invalid-url",
		Payload:        []byte(`{"message":"hello"}`),
		IdempotencyKey: "test-key",
	}

	err := delivery.Deliver(context.Background(), job)
	if err == nil {
		t.Fatal("expected request creation error, got nil")
	}
}

func TestNewHTTPDelivery(t *testing.T) {
	delivery := NewHTTPDelivery()

	if delivery.client == nil {
		t.Fatal("expected secure HTTP client, got nil")
	}

	if delivery.client.Timeout == 0 {
		t.Fatal("expected HTTP client timeout to be configured")
	}

	transport, ok := delivery.client.Transport.(*http.Transport)
	if !ok {
		t.Fatal("expected SSRF-safe HTTP transport")
	}

	if transport.DialContext == nil {
		t.Fatal("expected SSRF-safe dialer to be configured")
	}
}

func TestNewHTTPDeliveryWithClient(t *testing.T) {
	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	delivery := newHTTPDeliveryWithClient(client)

	if delivery.client != client {
		t.Fatal("expected injected HTTP client to be retained")
	}
}
