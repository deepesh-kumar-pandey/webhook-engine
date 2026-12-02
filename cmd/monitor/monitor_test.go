package monitor

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func createTestDatabase(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "test.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}

	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("failed to close test database: %v", err)
		}
	}()

	if _, err := db.Exec(`
		CREATE TABLE jobs (
			id TEXT PRIMARY KEY,
			status TEXT NOT NULL
		)
	`); err != nil {
		t.Fatalf("failed to create test table: %v", err)
	}

	return path
}

func TestNew(t *testing.T) {
	databasePath := createTestDatabase(t)

	testCases := []struct {
		name    string
		ctx     context.Context
		config  Config
		wantErr bool
	}{
		{
			name: "successful initialization",
			ctx:  context.Background(),
			config: Config{
				DatabasePath: databasePath,
				BusyTimeout:  5 * time.Second,
			},
		},
		{
			name: "nil context",
			ctx:  nil,
			config: Config{
				DatabasePath: databasePath,
				BusyTimeout:  5 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "empty database path",
			ctx:  context.Background(),
			config: Config{
				BusyTimeout: 5 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "zero busy timeout",
			ctx:  context.Background(),
			config: Config{
				DatabasePath: databasePath,
			},
			wantErr: true,
		},
		{
			name: "negative busy timeout",
			ctx:  context.Background(),
			config: Config{
				DatabasePath: databasePath,
				BusyTimeout:  -time.Second,
			},
			wantErr: true,
		},
		{
			name: "database does not exist",
			ctx:  context.Background(),
			config: Config{
				DatabasePath: filepath.Join(t.TempDir(), "missing.db"),
				BusyTimeout:  5 * time.Second,
			},
			wantErr: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			monitor, err := New(testCase.ctx, testCase.config)

			if testCase.wantErr {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}

				if monitor != nil {
					t.Fatal("expected nil monitor on initialization failure")
				}

				return
			}

			if err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}

			if monitor == nil {
				t.Fatal("expected a monitor, got nil")
			}

			if monitor.db == nil {
				t.Fatal("expected database connection, got nil")
			}

			if err := monitor.Close(); err != nil {
				t.Fatalf("failed to close monitor: %v", err)
			}
		})
	}
}

func TestNewResolvePathError(t *testing.T) {
	expectedErr := errors.New("simulated path resolution failure")

	originalResolveDatabasePath := resolveDatabasePath
	defer func() {
		resolveDatabasePath = originalResolveDatabasePath
	}()

	resolveDatabasePath = func(path string) (string, error) {
		return "", expectedErr
	}

	monitor, err := New(context.Background(), Config{
		DatabasePath: "test.db",
		BusyTimeout:  5 * time.Second,
	})

	if err == nil {
		t.Fatal("expected path resolution error")
	}

	if monitor != nil {
		t.Fatal("expected nil monitor")
	}

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected path resolution error, got: %v", err)
	}
}

func TestNewOpenDatabaseError(t *testing.T) {
	expectedErr := errors.New("simulated database open failure")

	originalOpenDatabase := openDatabase
	defer func() {
		openDatabase = originalOpenDatabase
	}()

	openDatabase = func(driverName, dataSourceName string) (*sql.DB, error) {
		return nil, expectedErr
	}

	monitor, err := New(context.Background(), Config{
		DatabasePath: "test.db",
		BusyTimeout:  5 * time.Second,
	})

	if err == nil {
		t.Fatal("expected database open error")
	}

	if monitor != nil {
		t.Fatal("expected nil monitor")
	}

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected database open error, got: %v", err)
	}
}

func TestNewReadOnly(t *testing.T) {
	databasePath := createTestDatabase(t)

	monitor, err := New(context.Background(), Config{
		DatabasePath: databasePath,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}
	defer monitor.Close()

	_, err = monitor.db.ExecContext(
		context.Background(),
		"INSERT INTO jobs (id, status) VALUES (?, ?)",
		"job-1",
		"pending",
	)

	if err == nil {
		t.Fatal("expected write operation to fail on read-only database")
	}
}

func TestNewPingAndCloseError(t *testing.T) {
	closeErr := errors.New("simulated database close failure")

	originalCloseDatabase := closeDatabase
	defer func() {
		closeDatabase = originalCloseDatabase
	}()

	closeDatabase = func(db *sql.DB) error {
		err := db.Close()
		return errors.Join(err, closeErr)
	}

	monitor, err := New(context.Background(), Config{
		DatabasePath: filepath.Join(t.TempDir(), "missing.db"),
		BusyTimeout:  5 * time.Second,
	})

	if err == nil {
		t.Fatal("expected initialization error")
	}

	if monitor != nil {
		t.Fatal("expected nil monitor")
	}

	if !errors.Is(err, closeErr) {
		t.Fatalf("expected close error, got: %v", err)
	}
}

func TestClose(t *testing.T) {
	databasePath := createTestDatabase(t)

	monitor, err := New(context.Background(), Config{
		DatabasePath: databasePath,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}

	if err := monitor.Close(); err != nil {
		t.Fatalf("failed to close monitor: %v", err)
	}

	if err := monitor.db.PingContext(context.Background()); err == nil {
		t.Fatal("expected database connection to be closed")
	}
}

func TestCloseError(t *testing.T) {
	databasePath := createTestDatabase(t)

	monitor, err := New(context.Background(), Config{
		DatabasePath: databasePath,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to initialize monitor: %v", err)
	}

	closeErr := errors.New("simulated database close failure")

	originalCloseDatabase := closeDatabase
	defer func() {
		closeDatabase = originalCloseDatabase
	}()

	closeDatabase = func(db *sql.DB) error {
		err := db.Close()
		return errors.Join(err, closeErr)
	}

	err = monitor.Close()

	if err == nil {
		t.Fatal("expected close error")
	}

	if !errors.Is(err, closeErr) {
		t.Fatalf("expected close error, got: %v", err)
	}
}

func TestCloseNilMonitor(t *testing.T) {
	var monitor *Monitor

	if err := monitor.Close(); err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
}

func TestCloseNilDatabase(t *testing.T) {
	monitor := &Monitor{}

	if err := monitor.Close(); err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
}

func TestNewWithCanceledContext(t *testing.T) {
	databasePath := createTestDatabase(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	monitor, err := New(ctx, Config{
		DatabasePath: databasePath,
		BusyTimeout:  5 * time.Second,
	})

	if err == nil {
		if monitor != nil {
			_ = monitor.Close()
		}

		t.Fatal("expected initialization to fail with canceled context")
	}

	if monitor != nil {
		t.Fatal("expected nil monitor")
	}

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}
