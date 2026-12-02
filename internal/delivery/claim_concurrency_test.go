package delivery

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrentClaimStrategies(t *testing.T) {
	testCases := []struct {
		name  string
		query string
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
				RETURNING id
			`,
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
				RETURNING id
			`,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			runConcurrentClaimTest(t, testCase.query, testCase.name == "BoundedCTE")
		})
	}
}

func runConcurrentClaimTest(
	t *testing.T,
	query string,
	boundedCTE bool,
) {
	t.Helper()

	environment := newBenchmarkEnvironment(t)
	ctx := context.Background()

	const (
		workerCount       = 8
		batchSize         = 25
		duePendingCount   = 4000
		expiredLeaseCount = 4000
		activeLeaseCount  = 4000
		futureJobCount    = 4000
		expectedClaims    = duePendingCount + expiredLeaseCount
	)

	now := time.Now()
	nowUnix := now.UnixNano()

	dueAt := now.Add(-time.Minute).UnixNano()
	futureAt := now.Add(time.Hour).UnixNano()
	expiredLease := now.Add(-time.Minute).UnixNano()
	activeLease := now.Add(time.Hour).UnixNano()
	newLease := now.Add(30 * time.Second).UnixNano()

	tx, err := environment.db.WriteDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin seed transaction: %v", err)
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
		t.Fatalf("prepare insert statement: %v", err)
	}

	insertJob := func(
		id string,
		status string,
		nextAttemptAt int64,
		lockedUntil any,
		createdAt int64,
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

	for i := 0; i < duePendingCount; i++ {
		insertJob(
			fmt.Sprintf("job-due-%05d", i),
			"pending",
			dueAt,
			nil,
			nowUnix+int64(i*2),
		)
	}

	for i := 0; i < expiredLeaseCount; i++ {
		insertJob(
			fmt.Sprintf("job-expired-%05d", i),
			"processing",
			dueAt,
			expiredLease,
			nowUnix+int64(i*2+1),
		)
	}

	for i := 0; i < activeLeaseCount; i++ {
		insertJob(
			fmt.Sprintf("job-active-%05d", i),
			"processing",
			dueAt,
			activeLease,
			nowUnix+int64(i),
		)
	}

	for i := 0; i < futureJobCount; i++ {
		insertJob(
			fmt.Sprintf("job-future-%05d", i),
			"pending",
			futureAt,
			nil,
			nowUnix+int64(i),
		)
	}

	if err := stmt.Close(); err != nil {
		_ = tx.Rollback()
		t.Fatalf("close insert statement: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit seed transaction: %v", err)
	}

	_, err = environment.db.WriteDB.ExecContext(
		ctx,
		`CREATE INDEX idx_jobs_processing_order
		 ON jobs(next_attempt_at, created_at, locked_until)
		 WHERE status = 'processing'`,
	)
	if err != nil {
		t.Fatalf("create diagnostic index: %v", err)
	}

	args := []any{
		"processing",
		newLease,
		nowUnix,
	}

	if boundedCTE {
		args = []any{
			"pending",
			nowUnix,
			batchSize,
			"processing",
			nowUnix,
			batchSize,
			"processing",
			newLease,
			nowUnix,
			batchSize,
		}
	} else {
		args = append(
			args,
			"pending",
			nowUnix,
			"processing",
			nowUnix,
			batchSize,
		)
	}

	var (
		wg           sync.WaitGroup
		mu           sync.Mutex
		seen         = make(map[string]struct{}, expectedClaims)
		workerErrors = make(chan error, workerCount)
	)

	for workerID := 0; workerID < workerCount; workerID++ {
		wg.Add(1)

		go func(workerID int) {
			defer wg.Done()

			claimStmt, err := environment.db.WriteDB.PrepareContext(
				ctx,
				query,
			)
			if err != nil {
				workerErrors <- fmt.Errorf(
					"worker %d prepare claim: %w",
					workerID,
					err,
				)
				return
			}
			defer claimStmt.Close()

			for {
				rows, err := claimStmt.QueryContext(ctx, args...)
				if err != nil {
					workerErrors <- fmt.Errorf(
						"worker %d claim: %w",
						workerID,
						err,
					)
					return
				}

				var claimedIDs []string

				for rows.Next() {
					var id string
					if err := rows.Scan(&id); err != nil {
						_ = rows.Close()
						workerErrors <- fmt.Errorf(
							"worker %d scan claimed ID: %w",
							workerID,
							err,
						)
						return
					}

					claimedIDs = append(claimedIDs, id)
				}

				if err := rows.Err(); err != nil {
					_ = rows.Close()
					workerErrors <- fmt.Errorf(
						"worker %d iterate rows: %w",
						workerID,
						err,
					)
					return
				}

				if err := rows.Close(); err != nil {
					workerErrors <- fmt.Errorf(
						"worker %d close rows: %w",
						workerID,
						err,
					)
					return
				}

				if len(claimedIDs) == 0 {
					return
				}

				mu.Lock()
				for _, id := range claimedIDs {
					if _, exists := seen[id]; exists {
						workerErrors <- fmt.Errorf(
							"job %s was claimed more than once",
							id,
						)
						mu.Unlock()
						return
					}
					seen[id] = struct{}{}
				}
				mu.Unlock()
			}
		}(workerID)
	}

	wg.Wait()
	close(workerErrors)

	for err := range workerErrors {
		t.Error(err)
	}

	if len(seen) != expectedClaims {
		t.Errorf(
			"expected %d unique claims, got %d",
			expectedClaims,
			len(seen),
		)
	}

	var remainingEligible int

	err = environment.db.ReadDB.QueryRowContext(
		ctx,
		`
			SELECT COUNT(*)
			FROM jobs
			WHERE
				(status = 'pending' AND next_attempt_at <= ?)
				OR
				(status = 'processing' AND locked_until <= ?)
		`,
		nowUnix,
		nowUnix,
	).Scan(&remainingEligible)
	if err != nil {
		t.Fatalf("count remaining eligible jobs: %v", err)
	}

	if remainingEligible != 0 {
		t.Errorf(
			"expected 0 remaining eligible jobs, got %d",
			remainingEligible,
		)
	}

	t.Logf(
		"Workers: %d | Unique claims: %d | Remaining eligible: %d",
		workerCount,
		len(seen),
		remainingEligible,
	)
}
