package delivery

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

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
	delivery := NewHTTPDelivery(client)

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

	delivery := NewHTTPDelivery(server.Client())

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

	delivery := NewHTTPDelivery(http.DefaultClient)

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
	delivery := NewHTTPDelivery(http.DefaultClient)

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

func TestNewHTTPDeliveryNilClient(t *testing.T) {
	delivery := NewHTTPDelivery(nil)

	if delivery.client == nil {
		t.Fatal("expected default HTTP client, got nil")
	}
}
