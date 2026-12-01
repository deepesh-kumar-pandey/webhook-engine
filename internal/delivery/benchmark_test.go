package delivery

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func BenchmarkWebhookIngestion(b *testing.B) {
	const totalJobs = 15000

	environment := newBenchmarkEnvironment(b)

	requestBody, err := json.Marshal(map[string]any{
		"target_url": environment.receiver.URL,
		"payload": map[string]any{
			"event": "benchmark",
			"data": map[string]any{
				"id": 123,
			},
		},
	})
	if err != nil {
		b.Fatalf("failed to create benchmark payload: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	iteration := 0

	for b.Loop() {
		for jobNumber := 0; jobNumber < totalJobs; jobNumber++ {
			request := httptest.NewRequest(
				http.MethodPost,
				"/webhooks",
				bytes.NewReader(requestBody),
			)

			request.Header.Set(
				"Content-Type",
				"application/json",
			)

			request.Header.Set(
				"Idempotency-Key",
				fmt.Sprintf("benchmark-%d-%d", iteration, jobNumber),
			)

			recorder := httptest.NewRecorder()
			environment.handler.ServeHTTP(recorder, request)

			if recorder.Code != http.StatusAccepted {
				b.Fatalf(
					"job %d: expected status %d, got %d: %s",
					jobNumber,
					http.StatusAccepted,
					recorder.Code,
					recorder.Body.String(),
				)
			}
		}

		iteration++
	}

	b.ReportMetric(
		float64(totalJobs*iteration)/b.Elapsed().Seconds(),
		"jobs/sec",
	)
}
