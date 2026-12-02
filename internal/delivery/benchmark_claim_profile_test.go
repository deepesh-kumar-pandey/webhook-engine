package delivery

import (
	"context"
	"fmt"
	"os"
	"runtime/pprof"
	"testing"
	"time"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

func TestProfileClaimOnly(t *testing.T) {
	const (
		totalJobs = 50000
		batchSize = 25
	)

	ctx := context.Background()
	environment := newBenchmarkEnvironment(t)

	now := time.Now()
	dueAt := now.Add(-time.Minute).UnixMilli()
	createdAt := now.UnixMilli()

	tx, err := environment.db.WriteDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin seed transaction: %v", err)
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
		t.Fatalf("failed to prepare seed statement: %v", err)
	}

	payload := []byte(`{"benchmark":true}`)

	for i := 1; i <= totalJobs; i++ {
		id := fmt.Sprintf("profile-job-%05d", i)

		_, err := insertStmt.ExecContext(
			ctx,
			id,
			environment.receiver.URL,
			payload,
			"key-"+id,
			jobpkg.StatusPending,
			0,
			5,
			dueAt,
			nil,
			"",
			createdAt+int64(i),
			createdAt+int64(i),
		)
		if err != nil {
			t.Fatalf("failed to seed job %s: %v", id, err)
		}
	}

	if err := insertStmt.Close(); err != nil {
		t.Fatalf("failed to close seed statement: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit seed transaction: %v", err)
	}

	// Increase SQLite page cache from 2 MB to 10 MB for this experiment.
	if _, err := environment.db.WriteDB.ExecContext(
		ctx,
		"PRAGMA cache_size = -10000",
	); err != nil {
		t.Fatalf("failed to increase SQLite cache size: %v", err)
	}

	// Warm up and cache the prepared Claim statement before profiling.
	warmupJobs, err := environment.repository.Claim(ctx, batchSize)
	if err != nil {
		t.Fatalf("failed to warm up Claim: %v", err)
	}
	if len(warmupJobs) != batchSize {
		t.Fatalf(
			"warm-up claimed %d jobs, expected %d",
			len(warmupJobs),
			batchSize,
		)
	}

	profileFile, err := os.Create("claim-only.prof")
	if err != nil {
		t.Fatalf("failed to create CPU profile: %v", err)
	}
	defer profileFile.Close()

	if err := pprof.StartCPUProfile(profileFile); err != nil {
		t.Fatalf("failed to start CPU profile: %v", err)
	}
	defer pprof.StopCPUProfile()

	totalClaimed := len(warmupJobs)

	for {
		claimedJobs, err := environment.repository.Claim(ctx, batchSize)
		if err != nil {
			t.Fatalf("failed to claim jobs: %v", err)
		}

		if len(claimedJobs) == 0 {
			break
		}

		totalClaimed += len(claimedJobs)
	}

	t.Logf("Total jobs claimed: %d", totalClaimed)
}
