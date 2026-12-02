package delivery

import (
	"context"
	"fmt"
	"testing"
	"time"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

func BenchmarkClaim(b *testing.B) {
	const (
		totalPendingJobs = 40000
		expiredLeaseJobs = 5000
		activeLeaseJobs  = 5000
		batchSize        = 25
	)

	ctx := context.Background()
	environment := newBenchmarkEnvironment(b)

	now := time.Now()
	dueAt := now.Add(-time.Minute).UnixMilli()
	futureAt := now.Add(time.Hour).UnixMilli()
	expiredLeaseAt := now.Add(-time.Minute).UnixMilli()
	activeLeaseAt := now.Add(time.Hour).UnixMilli()

	// Seed the database outside the timed benchmark.
	tx, err := environment.db.WriteDB.BeginTx(ctx, nil)
	if err != nil {
		b.Fatalf("failed to begin seed transaction: %v", err)
	}
	defer tx.Rollback()

	insertStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO jobs (
			id, target_url, payload, idempotency_key,
			status, attempts, max_attempts, next_attempt_at,
			locked_until, last_error, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		b.Fatalf("failed to prepare seed statement: %v", err)
	}

	payload := []byte(`{"benchmark":true}`)
	createdAt := now.UnixMilli()

	insertJob := func(
		id string,
		status jobpkg.Status,
		nextAttemptAt int64,
		lockedUntil any,
		createdAt int64,
	) {
		_, err := insertStmt.ExecContext(
			ctx,
			id,
			environment.receiver.URL,
			payload,
			"key-"+id,
			status,
			0,
			5,
			nextAttemptAt,
			lockedUntil,
			"",
			createdAt,
			createdAt,
		)
		if err != nil {
			b.Fatalf("failed to seed job %s: %v", id, err)
		}
	}

	for i := 1; i <= totalPendingJobs; i++ {
		id := fmt.Sprintf("job-pending-%05d", i)
		insertJob(
			id,
			jobpkg.StatusPending,
			futureAt,
			nil,
			createdAt+int64(i),
		)
	}

	for i := 1; i <= expiredLeaseJobs; i++ {
		id := fmt.Sprintf("job-expired-%05d", i)
		insertJob(
			id,
			jobpkg.StatusProcessing,
			dueAt,
			expiredLeaseAt,
			createdAt+int64(totalPendingJobs+i),
		)
	}

	for i := 1; i <= activeLeaseJobs; i++ {
		id := fmt.Sprintf("job-active-%05d", i)
		insertJob(
			id,
			jobpkg.StatusProcessing,
			dueAt,
			activeLeaseAt,
			createdAt+int64(totalPendingJobs+expiredLeaseJobs+i),
		)
	}

	if err := insertStmt.Close(); err != nil {
		b.Fatalf("failed to close seed statement: %v", err)
	}

	if err := tx.Commit(); err != nil {
		b.Fatalf("failed to commit seed transaction: %v", err)
	}

	// Increase SQLite page cache from 2 MB to 10 MB for this experiment.
	if _, err := environment.db.WriteDB.ExecContext(
		ctx,
		"PRAGMA cache_size = -10000",
	); err != nil {
		b.Fatalf("failed to increase SQLite cache size: %v", err)
	}

	// Reset expired leases between iterations, outside the timed section.
	resetStmt, err := environment.db.WriteDB.PrepareContext(
		ctx,
		`UPDATE jobs SET locked_until = ?, updated_at = ?
		 WHERE id LIKE 'job-expired-%'`,
	)
	if err != nil {
		b.Fatalf("failed to prepare reset statement: %v", err)
	}
	defer resetStmt.Close()

	resetExpiredJobs := func() {
		_, err := resetStmt.ExecContext(
			ctx,
			expiredLeaseAt,
			time.Now().UnixMilli(),
		)
		if err != nil {
			b.Fatalf("failed to reset expired jobs: %v", err)
		}
	}

	// Warm up Claim so the prepared statement is already cached.
	warmupJobs, err := environment.repository.Claim(ctx, batchSize)
	if err != nil {
		b.Fatalf("failed to warm up Claim: %v", err)
	}
	if len(warmupJobs) != batchSize {
		b.Fatalf(
			"warm-up claimed %d jobs, expected %d",
			len(warmupJobs),
			batchSize,
		)
	}

	resetExpiredJobs()

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		b.StopTimer()
		resetExpiredJobs()
		b.StartTimer()

		claimedJobs, err := environment.repository.Claim(ctx, batchSize)
		if err != nil {
			b.Fatalf("failed to claim jobs: %v", err)
		}

		if len(claimedJobs) != batchSize {
			b.Fatalf(
				"claimed %d jobs, expected %d",
				len(claimedJobs),
				batchSize,
			)
		}
	}

	b.ReportMetric(float64(batchSize), "jobs/op")
}
