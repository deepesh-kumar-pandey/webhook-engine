package monitor

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func createRecentTestDatabase(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "recent.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("failed to close test database: %v", err)
		}
	}()

	_, err = db.Exec(`
		CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			status TEXT NOT NULL,
			attempts INTEGER NOT NULL,
			created_at INTEGER NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("failed to create jobs table: %v", err)
	}

	_, err = db.Exec(`
		INSERT INTO jobs (id, status, attempts, created_at)
		VALUES
			('job-1', 'pending', 0, 1000),
			('job-2', 'processing', 2, 2000),
			('job-3', 'succeeded', 1, 3000),
			('job-4', 'dead_letter', 5, 4000)
	`)
	if err != nil {
		t.Fatalf("failed to insert test jobs: %v", err)
	}

	return path
}

type mockRecentRows struct {
	scanErr   error
	rowsErr   error
	nextCalls int
}

func (m *mockRecentRows) Next() bool {
	m.nextCalls++
	return m.nextCalls == 1
}

func (m *mockRecentRows) Scan(dest ...any) error {
	return m.scanErr
}

func (m *mockRecentRows) Err() error {
	return m.rowsErr
}

func (m *mockRecentRows) Close() error {
	return nil
}

func TestGetRecentJobs(t *testing.T) {
	databasePath := createRecentTestDatabase(t)

	monitor, err := New(context.Background(), Config{
		DatabasePath: databasePath,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}
	defer monitor.Close()

	testCases := []struct {
		name      string
		limit     int
		wantCount int
		wantFirst string
		wantErr   bool
	}{
		{
			name:      "retrieve all jobs",
			limit:     10,
			wantCount: 4,
			wantFirst: "job-4",
		},
		{
			name:      "retrieve limited jobs",
			limit:     2,
			wantCount: 2,
			wantFirst: "job-4",
		},
		{
			name:    "zero limit",
			limit:   0,
			wantErr: true,
		},
		{
			name:    "negative limit",
			limit:   -1,
			wantErr: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			jobs, err := monitor.GetRecentJobs(
				context.Background(),
				testCase.limit,
			)

			if testCase.wantErr {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(jobs) != testCase.wantCount {
				t.Fatalf(
					"expected %d jobs, got %d",
					testCase.wantCount,
					len(jobs),
				)
			}

			if len(jobs) > 0 && jobs[0].ID != testCase.wantFirst {
				t.Fatalf(
					"expected first job %q, got %q",
					testCase.wantFirst,
					jobs[0].ID,
				)
			}
		})
	}
}

func TestGetRecentJobsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			status TEXT NOT NULL,
			attempts INTEGER NOT NULL,
			created_at INTEGER NOT NULL
		)
	`)
	if err != nil {
		_ = db.Close()
		t.Fatalf("failed to create jobs table: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("failed to close database: %v", err)
	}

	monitor, err := New(context.Background(), Config{
		DatabasePath: path,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}
	defer monitor.Close()

	jobs, err := monitor.GetRecentJobs(context.Background(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(jobs) != 0 {
		t.Fatalf("expected no jobs, got %d", len(jobs))
	}
}

func TestGetRecentJobsNilMonitor(t *testing.T) {
	var monitor *Monitor

	jobs, err := monitor.GetRecentJobs(context.Background(), 10)

	if err == nil {
		t.Fatal("expected an error")
	}

	if jobs != nil {
		t.Fatal("expected nil jobs")
	}
}

func TestGetRecentJobsNilDatabase(t *testing.T) {
	monitor := &Monitor{}

	jobs, err := monitor.GetRecentJobs(context.Background(), 10)

	if err == nil {
		t.Fatal("expected an error")
	}

	if jobs != nil {
		t.Fatal("expected nil jobs")
	}
}

func TestGetRecentJobsQueryError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "invalid.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE another_table (
			id TEXT PRIMARY KEY
		)
	`)
	if err != nil {
		_ = db.Close()
		t.Fatalf("failed to create test table: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("failed to close database: %v", err)
	}

	monitor, err := New(context.Background(), Config{
		DatabasePath: path,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}
	defer monitor.Close()

	jobs, err := monitor.GetRecentJobs(context.Background(), 10)

	if err == nil {
		t.Fatal("expected query error")
	}

	if jobs != nil {
		t.Fatal("expected nil jobs")
	}
}

func TestGetRecentJobsCanceledContext(t *testing.T) {
	path := createRecentTestDatabase(t)

	monitor, err := New(context.Background(), Config{
		DatabasePath: path,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}
	defer monitor.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	jobs, err := monitor.GetRecentJobs(ctx, 10)

	if err == nil {
		t.Fatal("expected query error")
	}

	if jobs != nil {
		t.Fatal("expected nil jobs")
	}

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

func TestGetRecentJobsScanError(t *testing.T) {
	originalQuery := queryRecentJobs
	defer func() {
		queryRecentJobs = originalQuery
	}()

	queryRecentJobs = func(
		ctx context.Context,
		db *sql.DB,
		query string,
		args ...any,
	) (recentRows, error) {
		return &mockRecentRows{
			scanErr: errors.New("scan failure"),
		}, nil
	}

	monitor := &Monitor{
		db: &sql.DB{},
	}

	jobs, err := monitor.GetRecentJobs(context.Background(), 5)

	if err == nil {
		t.Fatal("expected scan error")
	}

	if jobs != nil {
		t.Fatalf("expected nil jobs, got %v", jobs)
	}
}

func TestGetRecentJobsRowsError(t *testing.T) {
	originalQuery := queryRecentJobs
	defer func() {
		queryRecentJobs = originalQuery
	}()

	queryRecentJobs = func(
		ctx context.Context,
		db *sql.DB,
		query string,
		args ...any,
	) (recentRows, error) {
		return &mockRecentRows{
			rowsErr: errors.New("iteration failure"),
		}, nil
	}

	monitor := &Monitor{
		db: &sql.DB{},
	}

	jobs, err := monitor.GetRecentJobs(context.Background(), 5)

	if err == nil {
		t.Fatal("expected iteration error")
	}

	if jobs != nil {
		t.Fatalf("expected nil jobs, got %v", jobs)
	}
}
