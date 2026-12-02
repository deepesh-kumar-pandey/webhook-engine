package delivery

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"
)

func BenchmarkClaimLeaseDistributions(b *testing.B) {
	distributions := []struct {
		name             string
		period           int
		expiredPerPeriod int
	}{
		{
			name:             "Expired1Percent",
			period:           100,
			expiredPerPeriod: 1,
		},
		{
			name:             "Expired10Percent",
			period:           10,
			expiredPerPeriod: 1,
		},
		{
			name:             "Expired50Percent",
			period:           2,
			expiredPerPeriod: 1,
		},
		{
			name:             "Expired90Percent",
			period:           10,
			expiredPerPeriod: 9,
		},
	}

	for _, distribution := range distributions {
		b.Run(distribution.name, func(b *testing.B) {
			benchmarkClaimLeaseDistribution(
				b,
				distribution.period,
				distribution.expiredPerPeriod,
			)
		})
	}
}

func benchmarkClaimLeaseDistribution(
	b *testing.B,
	period int,
	expiredPerPeriod int,
) {
	b.Helper()

	environment := newBenchmarkEnvironment(b)
	ctx := context.Background()

	now := time.Now()
	nowUnix := now.UnixNano()

	dueAt := now.Add(-time.Minute).UnixNano()
	futureAt := now.Add(time.Hour).UnixNano()
	expiredLease := now.Add(-time.Minute).UnixNano()
	activeLease := now.Add(time.Hour).UnixNano()
	newLease := now.Add(30 * time.Second).UnixNano()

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

	// 40,000 pending jobs that are not due.
	for i := 0; i < 40000; i++ {
		insertJob(
			fmt.Sprintf("job-future-%05d", i),
			"pending",
			futureAt,
			nil,
			now.Add(time.Duration(i)*time.Microsecond).UnixNano(),
		)
	}

	// 5,000 due pending jobs.
	for i := 0; i < 5000; i++ {
		createdAt := now.Add(
			time.Duration(i*3) * time.Microsecond,
		)

		insertJob(
			fmt.Sprintf("job-due-%05d", i),
			"pending",
			dueAt,
			nil,
			createdAt.UnixNano(),
		)
	}

	// 10,000 processing jobs with the requested expired-lease ratio.
	for i := 0; i < 10000; i++ {
		createdAt := now.Add(
			time.Duration(i*3+1) * time.Microsecond,
		)

		isExpired := i%period < expiredPerPeriod

		if isExpired {
			insertJob(
				fmt.Sprintf("job-expired-%05d", i),
				"processing",
				dueAt,
				expiredLease,
				createdAt.UnixNano(),
			)
		} else {
			insertJob(
				fmt.Sprintf("job-active-%05d", i),
				"processing",
				dueAt,
				activeLease,
				createdAt.UnixNano(),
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

	// Diagnostic index for the bounded candidate strategy.
	_, err = environment.db.WriteDB.ExecContext(
		ctx,
		`CREATE INDEX idx_jobs_processing_order
		 ON jobs(next_attempt_at, created_at, locked_until)
		 WHERE status = 'processing'`,
	)
	if err != nil {
		b.Fatalf("create diagnostic index: %v", err)
	}

	returningColumns := `
		RETURNING
			id, target_url, payload, idempotency_key, status,
			attempts, max_attempts, next_attempt_at, locked_until,
			last_error, created_at, updated_at
	`

	queries := []struct {
		name  string
		query string
		args  []any
	}{
		{
			name: "OriginalOR",
			query: `
				UPDATE jobs
				SET
					status = ?,
					locked_until = ?,
					updated_at = ?
				WHERE id IN (
					SELECT id
					FROM jobs
					WHERE
						(status = ? AND next_attempt_at <= ?)
						OR
						(status = ? AND locked_until <= ?)
					ORDER BY next_attempt_at, created_at
					LIMIT ?
				)
			` + returningColumns,
			args: []any{
				"processing",
				newLease,
				nowUnix,
				"pending",
				nowUnix,
				"processing",
				nowUnix,
				25,
			},
		},
		{
			name: "BoundedCTE",
			query: `
				WITH pending_candidates AS (
					SELECT id, next_attempt_at, created_at
					FROM jobs
					WHERE status = ?
					  AND next_attempt_at <= ?
					ORDER BY next_attempt_at, created_at
					LIMIT ?
				),
				expired_candidates AS (
					SELECT id, next_attempt_at, created_at
					FROM jobs
					WHERE status = ?
					  AND locked_until <= ?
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
			` + returningColumns,
			args: []any{
				"pending",
				nowUnix,
				25,
				"processing",
				nowUnix,
				25,
				"processing",
				newLease,
				nowUnix,
				25,
			},
		},
	}

	resetQuery := `
		UPDATE jobs
		SET
			status = CASE
				WHEN id LIKE 'job-due-%' THEN 'pending'
				ELSE 'processing'
			END,
			locked_until = CASE
				WHEN id LIKE 'job-expired-%' THEN ?
				WHEN id LIKE 'job-active-%' THEN ?
				ELSE NULL
			END,
			updated_at = ?
		WHERE id = ?
	`

	resetStmt, err := environment.db.WriteDB.PrepareContext(
		ctx,
		resetQuery,
	)
	if err != nil {
		b.Fatalf("prepare reset statement: %v", err)
	}
	defer resetStmt.Close()

	for _, testCase := range queries {
		b.Run(testCase.name, func(b *testing.B) {
			claimStmt, err := environment.db.WriteDB.PrepareContext(
				ctx,
				testCase.query,
			)
			if err != nil {
				b.Fatalf("prepare claim statement: %v", err)
			}
			defer claimStmt.Close()

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				rows, err := claimStmt.QueryContext(
					ctx,
					testCase.args...,
				)
				if err != nil {
					b.Fatalf("execute claim: %v", err)
				}

				var claimedIDs []string

				for rows.Next() {
					var (
						id             string
						targetURL      string
						payload        []byte
						idempotencyKey string
						status         string
						attempts       int
						maxAttempts    int
						nextAttemptAt  int64
						lockedUntil    sql.NullInt64
						lastError      string
						createdAt      int64
						updatedAt      int64
					)

					if err := rows.Scan(
						&id,
						&targetURL,
						&payload,
						&idempotencyKey,
						&status,
						&attempts,
						&maxAttempts,
						&nextAttemptAt,
						&lockedUntil,
						&lastError,
						&createdAt,
						&updatedAt,
					); err != nil {
						_ = rows.Close()
						b.Fatalf("scan claimed job: %v", err)
					}

					claimedIDs = append(claimedIDs, id)
				}

				if err := rows.Err(); err != nil {
					_ = rows.Close()
					b.Fatalf("iterate claimed jobs: %v", err)
				}

				if err := rows.Close(); err != nil {
					b.Fatalf("close claim rows: %v", err)
				}

				if len(claimedIDs) != 25 {
					b.Fatalf(
						"expected 25 claimed jobs, got %d",
						len(claimedIDs),
					)
				}

				// Restore the claimed jobs outside the timed section.
				b.StopTimer()

				for _, id := range claimedIDs {
					_, err := resetStmt.ExecContext(
						ctx,
						expiredLease,
						activeLease,
						nowUnix,
						id,
					)
					if err != nil {
						b.Fatalf("restore job %s: %v", id, err)
					}
				}

				b.StartTimer()
			}
		})
	}
}
