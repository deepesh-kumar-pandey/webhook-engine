package delivery

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func BenchmarkClaimOrdering(b *testing.B) {
	environment := newBenchmarkEnvironment(b)
	ctx := context.Background()

	now := time.Now()
	nowUnix := now.UnixNano()

	// Seed the same job distribution used by BenchmarkClaim.
	tx, err := environment.db.WriteDB.BeginTx(ctx, nil)
	if err != nil {
		b.Fatalf("begin transaction: %v", err)
	}

	insertQuery := `
		INSERT INTO jobs (
			id,
			target_url,
			payload,
			idempotency_key,
			status,
			attempts,
			max_attempts,
			next_attempt_at,
			locked_until,
			last_error,
			created_at,
			updated_at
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
		createdAt int64,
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
			createdAt,
			nowUnix,
		)
		if err != nil {
			b.Fatalf("insert job %s: %v", id, err)
		}
	}

	futurePending := now.Add(time.Hour).UnixNano()
	expiredLease := now.Add(-time.Minute).UnixNano()
	activeLease := now.Add(time.Hour).UnixNano()

	// 40,000 pending jobs that are not due.
	for i := 0; i < 40000; i++ {
		insertJob(
			fmt.Sprintf("job-pending-%05d", i),
			"pending",
			futurePending,
			nil,
			nowUnix,
		)
	}

	// 5,000 processing jobs with expired leases.
	for i := 0; i < 5000; i++ {
		createdAt := now.Add(time.Duration(i) * time.Microsecond).UnixNano()

		insertJob(
			fmt.Sprintf("job-expired-%05d", i),
			"processing",
			expiredLease,
			expiredLease,
			createdAt,
		)
	}

	// 5,000 processing jobs with active leases.
	for i := 0; i < 5000; i++ {
		insertJob(
			fmt.Sprintf("job-active-%05d", i),
			"processing",
			expiredLease,
			activeLease,
			nowUnix,
		)
	}

	if err := stmt.Close(); err != nil {
		_ = tx.Rollback()
		b.Fatalf("close insert statement: %v", err)
	}

	if err := tx.Commit(); err != nil {
		b.Fatalf("commit seed transaction: %v", err)
	}

	withOrderBy := `
		SELECT id
		FROM jobs
		WHERE
			(status = ? AND next_attempt_at <= ?)
			OR
			(status = ? AND locked_until <= ?)
		ORDER BY next_attempt_at, created_at
		LIMIT ?
	`

	withoutOrderBy := `
		SELECT id
		FROM jobs
		WHERE
			(status = ? AND next_attempt_at <= ?)
			OR
			(status = ? AND locked_until <= ?)
		LIMIT ?
	`

	b.Run("WithOrderBy", func(b *testing.B) {
		benchmarkClaimSelection(
			b,
			environment,
			ctx,
			withOrderBy,
			nowUnix,
		)
	})

	b.Run("WithoutOrderBy", func(b *testing.B) {
		benchmarkClaimSelection(
			b,
			environment,
			ctx,
			withoutOrderBy,
			nowUnix,
		)
	})
}

func benchmarkClaimSelection(
	b *testing.B,
	environment *benchmarkEnvironment,
	ctx context.Context,
	query string,
	nowUnix int64,
) {
	b.Helper()

	stmt, err := environment.db.ReadDB.PrepareContext(ctx, query)
	if err != nil {
		b.Fatalf("prepare selection query: %v", err)
	}
	defer stmt.Close()

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		rows, err := stmt.QueryContext(
			ctx,
			"pending",
			nowUnix,
			"processing",
			nowUnix,
			25,
		)
		if err != nil {
			b.Fatalf("execute selection query: %v", err)
		}

		count := 0

		for rows.Next() {
			var id string

			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				b.Fatalf("scan selected job: %v", err)
			}

			count++
		}

		if err := rows.Err(); err != nil {
			_ = rows.Close()
			b.Fatalf("iterate selected jobs: %v", err)
		}

		if err := rows.Close(); err != nil {
			b.Fatalf("close query rows: %v", err)
		}

		if count != 25 {
			b.Fatalf("expected 25 selected jobs, got %d", count)
		}
	}
}
