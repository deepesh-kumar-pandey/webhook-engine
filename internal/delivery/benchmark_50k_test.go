package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkWebhook50K(b *testing.B) {
	const (
		totalJobs   = 50000
		workerCount = 2
		batchSize   = 25
	)

	environment := newBenchmarkEnvironment(b)

	requestBody, err := json.Marshal(map[string]any{
		"target_url": environment.receiver.URL,
		"payload": map[string]any{
			"event": "50k-benchmark",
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

	// Phase 1: Ingest 50,000 jobs.
	ingestionStart := time.Now()

	for jobNumber := 0; jobNumber < totalJobs; jobNumber++ {
		request := httptest.NewRequest(
			http.MethodPost,
			"/webhooks",
			bytes.NewReader(requestBody),
		)

		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(
			"Idempotency-Key",
			fmt.Sprintf("50k-benchmark-%d", jobNumber),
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

	ingestionDuration := time.Since(ingestionStart)

	// Phase 2: Drain the queue using two workers.
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Minute,
	)
	defer cancel()

	var processed atomic.Int64
	var workerErrors atomic.Int64

	errorChannel := make(chan error, workerCount)
	var waitGroup sync.WaitGroup

	previousLogOutput := log.Writer()
	log.SetOutput(io.Discard)

	deliveryStart := time.Now()

	for workerNumber := 0; workerNumber < workerCount; workerNumber++ {
		waitGroup.Add(1)

		go func() {
			defer waitGroup.Done()

			for {
				count, err := environment.worker.ProcessBatch(
					ctx,
					batchSize,
				)
				if err != nil {
					workerErrors.Add(1)
					errorChannel <- err
					return
				}

				if count == 0 {
					return
				}

				processed.Add(int64(count))
			}
		}()
	}

	waitGroup.Wait()

	deliveryDuration := time.Since(deliveryStart)

	log.SetOutput(previousLogOutput)

	close(errorChannel)

	for err := range errorChannel {
		b.Errorf("worker processing failed: %v", err)
	}

	if workerErrors.Load() > 0 {
		b.Fatalf(
			"workers encountered %d processing errors",
			workerErrors.Load(),
		)
	}

	if processed.Load() != totalJobs {
		b.Fatalf(
			"expected %d processed jobs, got %d",
			totalJobs,
			processed.Load(),
		)
	}

	delivered := environment.deliveries.Load()

	if delivered != totalJobs {
		b.Fatalf(
			"expected %d deliveries, got %d",
			totalJobs,
			delivered,
		)
	}

	totalDuration := ingestionDuration + deliveryDuration

	b.ReportMetric(
		float64(totalJobs)/ingestionDuration.Seconds(),
		"ingest-jobs/sec",
	)

	b.ReportMetric(
		float64(totalJobs)/deliveryDuration.Seconds(),
		"delivery-jobs/sec",
	)

	b.ReportMetric(
		float64(totalJobs)/totalDuration.Seconds(),
		"end-to-end-jobs/sec",
	)

	b.ReportMetric(
		ingestionDuration.Seconds(),
		"ingest-sec",
	)

	b.ReportMetric(
		deliveryDuration.Seconds(),
		"drain-sec",
	)

	b.StopTimer()
}
