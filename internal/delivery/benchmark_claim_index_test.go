package delivery

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func BenchmarkClaimIndexStrategy(b *testing.B) {
	environment := newBenchmarkEnvironment(b)
	ctx := context.Background()

	now := time.Now()
	nowUnix := now.UnixNano()

	futurePending := now.Add(time.Hour).UnixNano()
	expiredLease := now.Add(-time.Minute).UnixNano()
	activeLease := now.Add(time.Hour).UnixNano()
	createdAt := now.Add(-time.Hour).UnixNano()

	tx, err := environment.db.WriteDB.BeginTx(ctx, nil)
	if err != nil {
		b.Fatalf("begin transaction: %v", err)
	}

	insertQuery := `
		INSERT INTO jobs (
			id, target_url, payload, idempotency_key,
			status, attempts, max_attempts, next_attempt_at,
			locked_until, last_error, created_at, updated_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	stmt, err := tx.PrepareContext(ctx, insertQuery)
	if err != nil {
		_ = tx.Rollback()
		b.Fatalf("prepare insert statement: %v", err)
	}

	insertJob := func(
		id string,
		status string,
		nextAttemptAt int64,
		lockedUntil any,
		jobCreatedAt int64,
	) {
		b.Helper()

		_, err := stmt.ExecContext(
			ctx,
			id,
			"https://example.com/webhook",
			[]byte(`{}`),
			"key-"+id,
			status,
			0,
			5,
			nextAttemptAt,
			lockedUntil,
			"",
			jobCreatedAt,
			nowUnix,
		)
		if err != nil {
			b.Fatalf("insert job %s: %v", id, err)
		}
	}

	// 40,000 pending jobs that are not due.
	for i := 0; i < 40000; i++ {
		insertJob(
			fmt.Sprintf("job-pending-%05d", i),
			"pending",
			futurePending,
			nil,
			createdAt,
		)
	}

	// 10,000 processing jobs with interleaved lease states.
	// Every job has a distinct creation timestamp.
	for i := 0; i < 10000; i++ {
		jobCreatedAt := now.Add(
			time.Duration(i) * time.Microsecond,
		).UnixNano()

		if i%2 == 0 {
			// 5,000 expired leases.
			insertJob(
				fmt.Sprintf("job-expired-%05d", i),
				"processing",
				expiredLease,
				expiredLease,
				jobCreatedAt,
			)
		} else {
			// 5,000 active leases.
			insertJob(
				fmt.Sprintf("job-active-%05d", i),
				"processing",
				expiredLease,
				activeLease,
				jobCreatedAt,
			)
		}
	}

	if err := stmt.Close(); err != nil {
		_ = tx.Rollback()
		b.Fatalf("close insert statement: %v", err)
	}

	if err := tx.Commit(); err != nil {
		b.Fatalf("commit seed transaction: %v", err)
	}

	_, err = environment.db.WriteDB.ExecContext(
		ctx,
		`CREATE INDEX idx_jobs_processing_order
		 ON jobs(next_attempt_at, created_at, locked_until)
		 WHERE status = 'processing'`,
	)
	if err != nil {
		b.Fatalf("create diagnostic index: %v", err)
	}

	queries := []struct {
		name  string
		query string
	}{
		{
			name: "ExistingIndex",
			query: `
				SELECT id
				FROM jobs INDEXED BY idx_jobs_expired_leases
				WHERE status = 'processing'
				  AND locked_until <= ?
				ORDER BY next_attempt_at, created_at
				LIMIT 25
			`,
		},
		{
			name: "OrderingIndex",
			query: `
				SELECT id
				FROM jobs INDEXED BY idx_jobs_processing_order
				WHERE status = 'processing'
				  AND locked_until <= ?
				ORDER BY next_attempt_at, created_at
				LIMIT 25
			`,
		},
	}

	for _, testCase := range queries {
		b.Run(testCase.name, func(b *testing.B) {
			queryStmt, err := environment.db.ReadDB.PrepareContext(
				ctx,
				testCase.query,
			)
			if err != nil {
				b.Fatalf("prepare query: %v", err)
			}
			defer queryStmt.Close()

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				rows, err := queryStmt.QueryContext(ctx, nowUnix)
				if err != nil {
					b.Fatalf("execute query: %v", err)
				}

				count := 0

				for rows.Next() {
					var id string

					if err := rows.Scan(&id); err != nil {
						_ = rows.Close()
						b.Fatalf("scan result: %v", err)
					}

					count++
				}

				if err := rows.Err(); err != nil {
					_ = rows.Close()
					b.Fatalf("iterate results: %v", err)
				}

				if err := rows.Close(); err != nil {
					b.Fatalf("close rows: %v", err)
				}

				if count != 25 {
					b.Fatalf("expected 25 jobs, got %d", count)
				}
			}
		})
	}
}
