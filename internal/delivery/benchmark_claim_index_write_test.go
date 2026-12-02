package delivery

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func BenchmarkClaimIndexWriteOverhead(b *testing.B) {
	for _, indexEnabled := range []struct {
		name    string
		enabled bool
	}{
		{name: "WithoutOrderingIndex", enabled: false},
		{name: "WithOrderingIndex", enabled: true},
	} {
		b.Run(indexEnabled.name, func(b *testing.B) {
			for _, operation := range []string{
				"CreatePending",
				"PendingToProcessing",
				"ProcessingToSucceeded",
				"ProcessingToPending",
			} {
				b.Run(operation, func(b *testing.B) {
					benchmarkClaimIndexWrite(
						b,
						indexEnabled.enabled,
						operation,
					)
				})
			}
		})
	}
}

func benchmarkClaimIndexWrite(
	b *testing.B,
	indexEnabled bool,
	operation string,
) {
	b.Helper()

	environment := newBenchmarkEnvironment(b)
	ctx := context.Background()

	if indexEnabled {
		_, err := environment.db.WriteDB.ExecContext(
			ctx,
			`CREATE INDEX idx_jobs_processing_order
			 ON jobs(next_attempt_at, created_at, locked_until)
			 WHERE status = 'processing'`,
		)
		if err != nil {
			b.Fatalf("create ordering index: %v", err)
		}
	}

	now := time.Now()
	nowUnix := now.UnixNano()
	leaseUntil := now.Add(time.Minute).UnixNano()

	insertQuery := `
		INSERT INTO jobs (
			id, target_url, payload, idempotency_key,
			status, attempts, max_attempts, next_attempt_at,
			locked_until, last_error, created_at, updated_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	if operation == "CreatePending" {
		stmt, err := environment.db.WriteDB.PrepareContext(
			ctx,
			insertQuery,
		)
		if err != nil {
			b.Fatalf("prepare insert: %v", err)
		}
		defer stmt.Close()

		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; b.Loop(); i++ {
			id := fmt.Sprintf("job-create-%d", i)

			_, err := stmt.ExecContext(
				ctx,
				id,
				"https://example.com/webhook",
				[]byte(`{}`),
				"key-"+id,
				"pending",
				0,
				5,
				nowUnix,
				nil,
				"",
				nowUnix,
				nowUnix,
			)
			if err != nil {
				b.Fatalf("insert job: %v", err)
			}
		}

		return
	}

	initialStatus := "pending"
	initialLease := any(nil)

	switch operation {
	case "PendingToProcessing":
		initialStatus = "pending"
	case "ProcessingToSucceeded", "ProcessingToPending":
		initialStatus = "processing"
		initialLease = leaseUntil
	default:
		b.Fatalf("unknown operation: %s", operation)
	}

	_, err := environment.db.WriteDB.ExecContext(
		ctx,
		insertQuery,
		"job-index-write-benchmark",
		"https://example.com/webhook",
		[]byte(`{}`),
		"key-index-write-benchmark",
		initialStatus,
		0,
		5,
		nowUnix,
		initialLease,
		"",
		nowUnix,
		nowUnix,
	)
	if err != nil {
		b.Fatalf("insert initial job: %v", err)
	}

	updateStmt, err := environment.db.WriteDB.PrepareContext(
		ctx,
		`UPDATE jobs
		 SET status = ?, locked_until = ?, updated_at = ?
		 WHERE id = ?`,
	)
	if err != nil {
		b.Fatalf("prepare update: %v", err)
	}
	defer updateStmt.Close()

	var (
		targetStatus string
		targetLease  any
		resetStatus  string
		resetLease   any
	)

	switch operation {
	case "PendingToProcessing":
		targetStatus = "processing"
		targetLease = leaseUntil
		resetStatus = "pending"

	case "ProcessingToSucceeded":
		targetStatus = "succeeded"
		resetStatus = "processing"
		resetLease = leaseUntil

	case "ProcessingToPending":
		targetStatus = "pending"
		resetStatus = "processing"
		resetLease = leaseUntil
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		_, err := updateStmt.ExecContext(
			ctx,
			targetStatus,
			targetLease,
			nowUnix,
			"job-index-write-benchmark",
		)
		if err != nil {
			b.Fatalf("update job: %v", err)
		}

		b.StopTimer()

		_, err = updateStmt.ExecContext(
			ctx,
			resetStatus,
			resetLease,
			nowUnix,
			"job-index-write-benchmark",
		)
		if err != nil {
			b.Fatalf("reset job: %v", err)
		}

		b.StartTimer()
	}
}
