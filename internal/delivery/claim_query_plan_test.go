package delivery

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestClaimQueryPlan(t *testing.T) {
	environment := newBenchmarkEnvironment(t)
	ctx := context.Background()

	now := time.Now()
	nowUnix := now.UnixNano()

	futurePending := now.Add(time.Hour).UnixNano()
	expiredLease := now.Add(-time.Minute).UnixNano()
	activeLease := now.Add(time.Hour).UnixNano()
	createdAt := now.Add(-time.Hour).UnixNano()

	tx, err := environment.db.WriteDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	defer tx.Rollback()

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
		t.Fatalf("prepare insert statement: %v", err)
	}
	defer stmt.Close()

	insertJob := func(
		id string,
		status string,
		nextAttemptAt int64,
		lockedUntil any,
	) {
		t.Helper()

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
			t.Fatalf("insert job %s: %v", id, err)
		}
	}

	// 40,000 pending jobs that are not due.
	for i := 0; i < 40000; i++ {
		insertJob(
			fmt.Sprintf("job-pending-%05d", i),
			"pending",
			futurePending,
			nil,
		)
	}

	// 5,000 processing jobs with expired leases.
	for i := 0; i < 5000; i++ {
		insertJob(
			fmt.Sprintf("job-expired-%05d", i),
			"processing",
			expiredLease,
			expiredLease,
		)
	}

	// 5,000 processing jobs with active leases.
	for i := 0; i < 5000; i++ {
		insertJob(
			fmt.Sprintf("job-active-%05d", i),
			"processing",
			expiredLease,
			activeLease,
		)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit seed transaction: %v", err)
	}

	// Diagnostic index: provides the required ordering while
	// allowing SQLite to check lease expiration.
	_, err = environment.db.WriteDB.ExecContext(
		ctx,
		`CREATE INDEX idx_jobs_processing_order
		 ON jobs(next_attempt_at, created_at, locked_until)
		 WHERE status = 'processing'`,
	)
	if err != nil {
		t.Fatalf("create diagnostic index: %v", err)
	}

	queries := []struct {
		name  string
		query string
		args  []any
	}{
		{
			name: "PendingJobs",
			query: `
				EXPLAIN QUERY PLAN
				SELECT id
				FROM jobs
				WHERE status = ?
				  AND next_attempt_at <= ?
				ORDER BY next_attempt_at, created_at
				LIMIT 25
			`,
			args: []any{"pending", nowUnix},
		},
		{
			name: "ExpiredLeases",
			query: `
				EXPLAIN QUERY PLAN
				SELECT id
				FROM jobs
				WHERE status = ?
				  AND locked_until <= ?
				ORDER BY next_attempt_at, created_at
				LIMIT 25
			`,
			args: []any{"processing", nowUnix},
		},
		{
			name: "CombinedClaimCandidates",
			query: `
				EXPLAIN QUERY PLAN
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
			name: "CombinedBoundedCandidates",
			query: `
				EXPLAIN QUERY PLAN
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

	for _, testCase := range queries {
		t.Run(testCase.name, func(t *testing.T) {
			rows, err := environment.db.ReadDB.QueryContext(
				ctx,
				testCase.query,
				testCase.args...,
			)
			if err != nil {
				t.Fatalf("execute query plan: %v", err)
			}
			defer rows.Close()

			t.Log("SQLite query execution plan:")

			for rows.Next() {
				var id int
				var parent int
				var notUsed int
				var detail string

				if err := rows.Scan(
					&id,
					&parent,
					&notUsed,
					&detail,
				); err != nil {
					t.Fatalf("scan query plan: %v", err)
				}

				t.Logf("%d | %d | %s", id, parent, detail)
			}

			if err := rows.Err(); err != nil {
				t.Fatalf("iterate query plan: %v", err)
			}
		})
	}
}
