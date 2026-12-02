package delivery

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func BenchmarkClaimCandidateStrategies(b *testing.B) {
	environment := newBenchmarkEnvironment(b)
	ctx := context.Background()

	now := time.Now()
	nowUnix := now.UnixNano()

	dueAt := now.Add(-time.Minute).UnixNano()
	futureAt := now.Add(time.Hour).UnixNano()
	expiredLease := now.Add(-time.Minute).UnixNano()
	activeLease := now.Add(time.Hour).UnixNano()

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

	// 5,000 due pending jobs, 5,000 expired leases,
	// and 5,000 active leases with interleaved creation times.
	for i := 0; i < 5000; i++ {
		base := now.Add(time.Duration(i*3) * time.Microsecond)

		insertJob(
			fmt.Sprintf("job-due-%05d", i),
			"pending",
			dueAt,
			nil,
			base.UnixNano(),
		)

		insertJob(
			fmt.Sprintf("job-expired-%05d", i),
			"processing",
			dueAt,
			expiredLease,
			base.Add(time.Microsecond).UnixNano(),
		)

		insertJob(
			fmt.Sprintf("job-active-%05d", i),
			"processing",
			dueAt,
			activeLease,
			base.Add(2*time.Microsecond).UnixNano(),
		)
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

	queries := []struct {
		name  string
		query string
		args  []any
	}{
		{
			name: "OriginalOR",
			query: `
				SELECT id
				FROM jobs
				WHERE
					(status = ? AND next_attempt_at <= ?)
					OR
					(status = ? AND locked_until <= ?)
				ORDER BY next_attempt_at, created_at
				LIMIT ?
			`,
			args: []any{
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
			`,
			args: []any{
				"pending",
				nowUnix,
				25,
				"processing",
				nowUnix,
				25,
				25,
			},
		},
	}

	collectCandidates := func(query string, args []any) []string {
		b.Helper()

		rows, err := environment.db.ReadDB.QueryContext(
			ctx,
			query,
			args...,
		)
		if err != nil {
			b.Fatalf("execute candidate query: %v", err)
		}
		defer rows.Close()

		var ids []string

		for rows.Next() {
			var id string

			if err := rows.Scan(&id); err != nil {
				b.Fatalf("scan candidate: %v", err)
			}

			ids = append(ids, id)
		}

		if err := rows.Err(); err != nil {
			b.Fatalf("iterate candidates: %v", err)
		}

		return ids
	}

	// Verify that both strategies return the same ordered candidates.
	expected := collectCandidates(queries[0].query, queries[0].args)
	actual := collectCandidates(queries[1].query, queries[1].args)

	if len(expected) != 25 {
		b.Fatalf("original query returned %d candidates, expected 25", len(expected))
	}

	if !reflect.DeepEqual(expected, actual) {
		b.Fatal("candidate strategies returned different ordered results")
	}

	for _, testCase := range queries {
		b.Run(testCase.name, func(b *testing.B) {
			queryStmt, err := environment.db.ReadDB.PrepareContext(
				ctx,
				testCase.query,
			)
			if err != nil {
				b.Fatalf("prepare candidate query: %v", err)
			}
			defer queryStmt.Close()

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				rows, err := queryStmt.QueryContext(
					ctx,
					testCase.args...,
				)
				if err != nil {
					b.Fatalf("execute candidate query: %v", err)
				}

				count := 0

				for rows.Next() {
					var id string

					if err := rows.Scan(&id); err != nil {
						_ = rows.Close()
						b.Fatalf("scan candidate: %v", err)
					}

					count++
				}

				if err := rows.Err(); err != nil {
					_ = rows.Close()
					b.Fatalf("iterate candidates: %v", err)
				}

				if err := rows.Close(); err != nil {
					b.Fatalf("close candidate rows: %v", err)
				}

				if count != 25 {
					b.Fatalf("expected 25 candidates, got %d", count)
				}
			}
		})
	}
}
