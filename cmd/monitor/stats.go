package monitor

import (
	"context"
	"fmt"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

type Stats struct {
	Total         int
	Pending       int
	Processing    int
	Succeeded     int
	DeadLetter    int
	TotalAttempts int
}

func (m *Monitor) GetStats(ctx context.Context) (*Stats, error) {
	if m == nil || m.db == nil {
		return nil, fmt.Errorf("monitor database is not initialized")
	}

	var stats Stats

	err := m.db.QueryRowContext(
		ctx,
		`SELECT
			COUNT(*),
			COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(attempts), 0)
		FROM jobs`,
		jobpkg.StatusPending,
		jobpkg.StatusProcessing,
		jobpkg.StatusSucceeded,
		jobpkg.StatusDeadLetter,
	).Scan(
		&stats.Total,
		&stats.Pending,
		&stats.Processing,
		&stats.Succeeded,
		&stats.DeadLetter,
		&stats.TotalAttempts,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve job statistics: %w", err)
	}

	return &stats, nil
}
