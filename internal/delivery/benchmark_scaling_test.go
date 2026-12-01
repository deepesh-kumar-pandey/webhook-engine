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

func BenchmarkWorkerScaling(b *testing.B) {
	const (
		totalJobs = 15000
		batchSize = 25
	)

	workerCounts := []int{2, 4, 8}

	for _, workerCount := range workerCounts {
		b.Run(fmt.Sprintf("Workers-%d", workerCount), func(b *testing.B) {
			environment := newBenchmarkEnvironment(b)

			requestBody, err := json.Marshal(map[string]any{
				"target_url": environment.receiver.URL,
				"payload": map[string]any{
					"event": "worker-scaling-benchmark",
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
				deliveryStartCount := environment.deliveries.Load()

				// Phase 1: Ingest the jobs.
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
						fmt.Sprintf(
							"scaling-%d-%d-%d",
							workerCount,
							iteration,
							jobNumber,
						),
					)

					recorder := httptest.NewRecorder()
					environment.handler.ServeHTTP(recorder, request)

					if recorder.Code != http.StatusAccepted {
						b.Fatalf(
							"iteration %d, job %d: expected status %d, got %d: %s",
							iteration,
							jobNumber,
							http.StatusAccepted,
							recorder.Code,
							recorder.Body.String(),
						)
					}
				}

				ingestionDuration := time.Since(ingestionStart)

				// Phase 2: Process jobs concurrently.
				ctx, cancel := context.WithTimeout(
					context.Background(),
					2*time.Minute,
				)

				var processed atomic.Int64
				var workerErrors atomic.Int64

				errorChannel := make(chan error, workerCount)
				var waitGroup sync.WaitGroup

				previousLogOutput := log.Writer()
				log.SetOutput(io.Discard)

				deliveryStart := time.Now()

				for i := 0; i < workerCount; i++ {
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
				cancel()

				close(errorChannel)

				for err := range errorChannel {
					b.Errorf("worker processing failed: %v", err)
				}

				if workerErrors.Load() > 0 {
					b.Fatalf(
						"%d workers encountered processing errors",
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

				delivered := environment.deliveries.Load() - deliveryStartCount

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
					deliveryDuration.Seconds()*1000,
					"drain-ms",
				)

				// Reset the database outside the measured interval.
				b.StopTimer()

				_, err := environment.db.WriteDB.ExecContext(
					context.Background(),
					"DELETE FROM jobs",
				)
				if err != nil {
					b.Fatalf("failed to reset benchmark database: %v", err)
				}

				iteration++

				b.StartTimer()
			}

			b.StopTimer()
		})
	}
}
