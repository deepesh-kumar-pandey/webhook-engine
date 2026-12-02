package monitor

import (
	"context"
	"database/sql"
	"fmt"
)

type RecentJob struct {
	ID       string
	Status   string
	Attempts int
}

type recentRows interface {
	Next() bool
	Scan(...any) error
	Err() error
	Close() error
}

var queryRecentJobs = func(ctx context.Context, db *sql.DB, query string, args ...any) (recentRows, error) {
	return db.QueryContext(ctx, query, args...)
}

func (m *Monitor) GetRecentJobs(ctx context.Context, limit int) ([]RecentJob, error) {
	if m == nil || m.db == nil {
		return nil, fmt.Errorf("monitor database is not initialized")
	}

	if limit <= 0 {
		return nil, fmt.Errorf("limit must be greater than zero")
	}

	rows, err := queryRecentJobs(ctx, m.db, `
		SELECT id, status, attempts
		FROM jobs
		ORDER BY created_at DESC, id DESC
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve recent jobs: %w", err)
	}
	defer rows.Close()

	jobs := make([]RecentJob, 0, limit)

	for rows.Next() {
		var job RecentJob
		if err := rows.Scan(&job.ID, &job.Status, &job.Attempts); err != nil {
			return nil, fmt.Errorf("failed to scan recent job: %w", err)
		}
		jobs = append(jobs, job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate recent jobs: %w", err)
	}

	return jobs, nil
}
