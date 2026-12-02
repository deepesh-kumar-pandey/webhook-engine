package monitor

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func createStatsTestDatabase(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "stats.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			status TEXT NOT NULL,
			attempts INTEGER NOT NULL
		)
	`)
	if err != nil {
		db.Close()
		t.Fatalf("failed to create jobs table: %v", err)
	}

	_, err = db.Exec(`
		INSERT INTO jobs (id, status, attempts) VALUES
		('job-1', 'pending', 0),
		('job-2', 'processing', 1),
		('job-3', 'succeeded', 2),
		('job-4', 'dead_letter', 5),
		('job-5', 'succeeded', 3)
	`)
	if err != nil {
		db.Close()
		t.Fatalf("failed to insert test jobs: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("failed to close database: %v", err)
	}

	return path
}

func TestGetStats(t *testing.T) {
	databasePath := createStatsTestDatabase(t)

	monitor, err := New(context.Background(), Config{
		DatabasePath: databasePath,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}
	defer monitor.Close()

	got, err := monitor.GetStats(context.Background())
	if err != nil {
		t.Fatalf("failed to get statistics: %v", err)
	}

	want := &Stats{
		Total:         5,
		Pending:       1,
		Processing:    1,
		Succeeded:     2,
		DeadLetter:    1,
		TotalAttempts: 11,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("GetStats() = %+v, want %+v", got, want)
	}
}

func TestGetStatsEmptyDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			status TEXT NOT NULL,
			attempts INTEGER NOT NULL
		)
	`)
	if err != nil {
		db.Close()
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

	got, err := monitor.GetStats(context.Background())
	if err != nil {
		t.Fatalf("failed to get statistics: %v", err)
	}

	want := &Stats{}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("GetStats() = %+v, want %+v", got, want)
	}
}

func TestGetStatsNilMonitor(t *testing.T) {
	var monitor *Monitor

	_, err := monitor.GetStats(context.Background())
	if err == nil {
		t.Fatal("expected error for nil monitor")
	}
}

func TestGetStatsClosedDatabase(t *testing.T) {
	path := createStatsTestDatabase(t)

	monitor, err := New(context.Background(), Config{
		DatabasePath: path,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}

	if err := monitor.Close(); err != nil {
		t.Fatalf("failed to close monitor: %v", err)
	}

	_, err = monitor.GetStats(context.Background())
	if err == nil {
		t.Fatal("expected error from closed database")
	}
}
