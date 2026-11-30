package delivery

import (
	"bytes"
	"context"
	"fmt"
	"net/http"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

type HTTPDelivery struct {
	client *http.Client
}

// NewHTTPDelivery creates an HTTP delivery instance with SSRF protection.
func NewHTTPDelivery() *HTTPDelivery {
	return &HTTPDelivery{
		client: newSecureHTTPClient(),
	}
}

// newHTTPDeliveryWithClient allows tests to inject a custom HTTP client.
func newHTTPDeliveryWithClient(client *http.Client) *HTTPDelivery {
	return &HTTPDelivery{
		client: client,
	}
}

func (d *HTTPDelivery) Deliver(ctx context.Context, job *jobpkg.Job) error {
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		job.TargetURL,
		bytes.NewReader(job.Payload),
	)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", job.IdempotencyKey)

	resp, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to deliver job: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned unsuccessful status: %d", resp.StatusCode)
	}

	return nil
}
