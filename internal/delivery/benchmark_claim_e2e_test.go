package delivery

import (
	"bytes"
	"context"
	"database/sql"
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

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
	repositorypkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/repository"
	workerpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/worker"
)

const boundedClaimQuery = `
	WITH pending_candidates AS (
		SELECT id, next_attempt_at, created_at
		FROM jobs
		WHERE status = ? AND next_attempt_at <= ?
		ORDER BY next_attempt_at, created_at
		LIMIT ?
	),
	expired_candidates AS (
		SELECT id, next_attempt_at, created_at
		FROM jobs
		WHERE status = ? AND locked_until <= ?
		ORDER BY next_attempt_at, created_at
		LIMIT ?
	)
	UPDATE jobs
	SET
		status = ?,
		locked_until = ?,
		updated_at = ?
	WHERE id IN (
		SELECT id
		FROM (
			SELECT id, next_attempt_at, created_at
			FROM pending_candidates

			UNION ALL

			SELECT id, next_attempt_at, created_at
			FROM expired_candidates
		)
		ORDER BY next_attempt_at, created_at
		LIMIT ?
	)
	RETURNING
		id, target_url, payload, idempotency_key, status,
		attempts, max_attempts, next_attempt_at, locked_until,
		last_error, created_at, updated_at
`

type boundedClaimRepository struct {
	repositorypkg.JobRepository
	db   *sql.DB
	stmt *sql.Stmt
}

func newBoundedClaimRepository(
	ctx context.Context,
	repository repositorypkg.JobRepository,
	db *sql.DB,
) (*boundedClaimRepository, error) {
	_, err := db.ExecContext(
		ctx,
		`CREATE INDEX idx_jobs_processing_order
		 ON jobs(next_attempt_at, created_at, locked_until)
		 WHERE status = 'processing'`,
	)
	if err != nil {
		return nil, fmt.Errorf("create ordering index: %w", err)
	}

	stmt, err := db.PrepareContext(ctx, boundedClaimQuery)
	if err != nil {
		return nil, fmt.Errorf("prepare bounded claim query: %w", err)
	}

	return &boundedClaimRepository{
		JobRepository: repository,
		db:            db,
		stmt:          stmt,
	}, nil
}

func (r *boundedClaimRepository) Close() error {
	return r.stmt.Close()
}

func (r *boundedClaimRepository) Claim(
	ctx context.Context,
	limit int,
) ([]*jobpkg.Job, error) {
	if limit <= 0 {
		return []*jobpkg.Job{}, nil
	}

	now := time.Now()
	nowTimestamp := now.UnixMilli()
	lockedUntilTimestamp := now.Add(30 * time.Second).UnixMilli()

	rows, err := r.stmt.QueryContext(
		ctx,
		jobpkg.StatusPending,
		nowTimestamp,
		limit,
		jobpkg.StatusProcessing,
		nowTimestamp,
		limit,
		jobpkg.StatusProcessing,
		lockedUntilTimestamp,
		nowTimestamp,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to claim jobs using bounded query: %w", err)
	}
	defer rows.Close()

	jobs := make([]*jobpkg.Job, 0, limit)

	for rows.Next() {
		var job jobpkg.Job

		var nextAttemptAt int64
		var lockedUntil sql.NullInt64
		var createdAt int64
		var updatedAt int64

		if err := rows.Scan(
			&job.ID,
			&job.TargetURL,
			&job.Payload,
			&job.IdempotencyKey,
			&job.Status,
			&job.Attempts,
			&job.MaxAttempts,
			&nextAttemptAt,
			&lockedUntil,
			&job.LastError,
			&createdAt,
			&updatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan claimed job: %w", err)
		}

		job.NextAttemptAt = time.UnixMilli(nextAttemptAt)
		job.CreatedAt = time.UnixMilli(createdAt)
		job.UpdatedAt = time.UnixMilli(updatedAt)

		if lockedUntil.Valid {
			lockedTime := time.UnixMilli(lockedUntil.Int64)
			job.LockedUntil = &lockedTime
		}

		jobs = append(jobs, &job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate claimed jobs: %w", err)
	}

	return jobs, nil
}

func BenchmarkClaimEndToEnd(b *testing.B) {
	strategies := []struct {
		name string
	}{
		{name: "OriginalOR"},
		{name: "BoundedCTE"},
	}

	for _, strategy := range strategies {
		b.Run(strategy.name, func(b *testing.B) {
			benchmarkClaimEndToEnd(b, strategy.name)
		})
	}
}

func benchmarkClaimEndToEnd(b *testing.B, strategy string) {
	const (
		totalJobs   = 15000
		workerCount = 4
		batchSize   = 25
	)

	b.Helper()

	environment := newBenchmarkEnvironment(b)
	ctx := context.Background()

	if strategy == "BoundedCTE" {
		boundedRepository, err := newBoundedClaimRepository(
			ctx,
			environment.repository,
			environment.db.WriteDB,
		)
		if err != nil {
			b.Fatalf("initialize bounded repository: %v", err)
		}
		b.Cleanup(func() {
			if err := boundedRepository.Close(); err != nil {
				b.Errorf("close bounded repository: %v", err)
			}
		})

		delivery := newHTTPDeliveryWithClient(&http.Client{
			Timeout: 10 * time.Second,
		})

		environment.worker = workerpkg.NewWorker(
			boundedRepository,
			delivery,
		)
	}

	requestBody, err := json.Marshal(map[string]any{
		"target_url": environment.receiver.URL,
		"payload": map[string]any{
			"event": "claim-e2e-benchmark",
			"data": map[string]any{
				"id": 123,
			},
		},
	})
	if err != nil {
		b.Fatalf("create benchmark payload: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	iteration := 0

	for b.Loop() {
		deliveryStartCount := environment.deliveries.Load()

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
				fmt.Sprintf("claim-e2e-%d-%d", iteration, jobNumber),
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

		workerContext, cancel := context.WithTimeout(
			ctx,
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
						workerContext,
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
			b.Fatalf("workers encountered %d errors", workerErrors.Load())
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
			ingestionDuration.Seconds()*1000,
			"ingest-ms",
		)
		b.ReportMetric(
			deliveryDuration.Seconds()*1000,
			"drain-ms",
		)

		b.StopTimer()

		_, err := environment.db.WriteDB.ExecContext(
			ctx,
			"DELETE FROM jobs",
		)
		if err != nil {
			b.Fatalf("reset benchmark database: %v", err)
		}

		iteration++

		b.StartTimer()
	}
}
