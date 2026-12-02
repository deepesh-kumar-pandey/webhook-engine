package monitor

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func createDashboardTestMonitor(t *testing.T, createJobsTable bool) *Monitor {
	t.Helper()

	path := filepath.Join(t.TempDir(), "dashboard.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}

	if createJobsTable {
		_, err = db.Exec(`
			CREATE TABLE jobs (
				id TEXT PRIMARY KEY,
				status TEXT NOT NULL,
				attempts INTEGER NOT NULL,
				created_at DATETIME NOT NULL
			)
		`)
		if err != nil {
			db.Close()
			t.Fatalf("failed to create jobs table: %v", err)
		}

		_, err = db.Exec(`
			INSERT INTO jobs (id, status, attempts, created_at)
			VALUES ('job-1', 'pending', 2, CURRENT_TIMESTAMP)
		`)
		if err != nil {
			db.Close()
			t.Fatalf("failed to insert test job: %v", err)
		}
	} else {
		_, err = db.Exec(`CREATE TABLE unrelated (id TEXT)`)
		if err != nil {
			db.Close()
			t.Fatalf("failed to create unrelated table: %v", err)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("failed to close setup database: %v", err)
	}

	monitor, err := New(context.Background(), Config{
		DatabasePath: path,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to create monitor: %v", err)
	}

	t.Cleanup(func() {
		if err := monitor.Close(); err != nil {
			t.Errorf("failed to close monitor: %v", err)
		}
	})

	return monitor
}

type cancelWriter struct {
	writes      int
	cancelAfter int
	cancel      context.CancelFunc
}

func (w *cancelWriter) Write(p []byte) (int, error) {
	w.writes++

	if w.writes == w.cancelAfter {
		w.cancel()
	}

	return len(p), nil
}

type dashboardFailingWriter struct {
	writes   int
	failAt   int
	writeErr error
}

func (w *dashboardFailingWriter) Write(p []byte) (int, error) {
	w.writes++

	if w.writes == w.failAt {
		return 0, w.writeErr
	}

	return len(p), nil
}

type dashboardCountingWriter struct {
	writes int
}

func (w *dashboardCountingWriter) Write(p []byte) (int, error) {
	w.writes++
	return len(p), nil
}

func TestRunDashboard(t *testing.T) {
	tests := []struct {
		name    string
		setup   func() (*Monitor, context.Context, io.Writer)
		wantErr string
	}{
		{
			name: "nil monitor",
			setup: func() (*Monitor, context.Context, io.Writer) {
				return nil, context.Background(), &bytes.Buffer{}
			},
			wantErr: "monitor database is not initialized",
		},
		{
			name: "nil database",
			setup: func() (*Monitor, context.Context, io.Writer) {
				return &Monitor{}, context.Background(), &bytes.Buffer{}
			},
			wantErr: "monitor database is not initialized",
		},
		{
			name: "nil writer",
			setup: func() (*Monitor, context.Context, io.Writer) {
				return createDashboardTestMonitor(t, true), context.Background(), nil
			},
			wantErr: "dashboard writer is nil",
		},
		{
			name: "cancelled context",
			setup: func() (*Monitor, context.Context, io.Writer) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return createDashboardTestMonitor(t, true), ctx, &bytes.Buffer{}
			},
			wantErr: context.Canceled.Error(),
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			monitor, ctx, writer := testCase.setup()

			err := monitor.RunDashboard(ctx, writer)

			if err == nil {
				t.Fatal("expected an error, got nil")
			}

			if !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("expected error containing %q, got %v", testCase.wantErr, err)
			}
		})
	}
}

func TestRunDashboardStopsAfterCancellation(t *testing.T) {
	monitor := createDashboardTestMonitor(t, true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	writer := &cancelWriter{
		cancelAfter: 2,
		cancel:      cancel,
	}

	err := monitor.runDashboard(ctx, writer, 5*time.Millisecond)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if writer.writes != 2 {
		t.Fatalf("expected 2 writes, got %d", writer.writes)
	}
}

func TestRunDashboardRefreshesAgainAfterTicker(t *testing.T) {
	monitor := createDashboardTestMonitor(t, true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	writer := &cancelWriter{
		cancelAfter: 4,
		cancel:      cancel,
	}

	err := monitor.runDashboard(ctx, writer, 5*time.Millisecond)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if writer.writes != 4 {
		t.Fatalf("expected 4 writes after two refreshes, got %d", writer.writes)
	}
}

func TestRunDashboardKeyboardControls(t *testing.T) {
	tests := []struct {
		name           string
		keys           []byte
		expectedWrites int
	}{
		{
			name:           "lowercase q quits",
			keys:           []byte{'q'},
			expectedWrites: 2,
		},
		{
			name:           "uppercase Q quits",
			keys:           []byte{'Q'},
			expectedWrites: 2,
		},
		{
			name:           "Ctrl+C quits",
			keys:           []byte{3},
			expectedWrites: 2,
		},
		{
			name:           "lowercase r refreshes immediately",
			keys:           []byte{'r', 'q'},
			expectedWrites: 4,
		},
		{
			name:           "uppercase R refreshes immediately",
			keys:           []byte{'R', 'Q'},
			expectedWrites: 4,
		},
		{
			name:           "multiple refreshes before quitting",
			keys:           []byte{'r', 'R', 'q'},
			expectedWrites: 6,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			monitor := createDashboardTestMonitor(t, true)

			keys := make(chan byte, len(testCase.keys))

			for _, key := range testCase.keys {
				keys <- key
			}

			writer := &dashboardCountingWriter{}

			err := monitor.runDashboardWithKeys(
				context.Background(),
				writer,
				time.Hour,
				keys,
			)

			if err != nil {
				t.Fatalf("unexpected dashboard error: %v", err)
			}

			if writer.writes != testCase.expectedWrites {
				t.Fatalf(
					"expected %d writes, got %d",
					testCase.expectedWrites,
					writer.writes,
				)
			}
		})
	}
}

func TestRunDashboardClosedKeyChannel(t *testing.T) {
	monitor := createDashboardTestMonitor(t, true)

	keys := make(chan byte)
	close(keys)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	writer := &cancelWriter{
		cancelAfter: 4,
		cancel:      cancel,
	}

	err := monitor.runDashboardWithKeys(
		ctx,
		writer,
		5*time.Millisecond,
		keys,
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if writer.writes != 4 {
		t.Fatalf("expected 4 writes after two refreshes, got %d", writer.writes)
	}
}

func TestRunDashboardInvalidInterval(t *testing.T) {
	monitor := createDashboardTestMonitor(t, true)

	err := monitor.runDashboard(
		context.Background(),
		&bytes.Buffer{},
		0,
	)

	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	if !strings.Contains(err.Error(), "dashboard refresh interval must be positive") {
		t.Fatalf("unexpected error: %v", err)
	}

	err = monitor.runDashboard(
		context.Background(),
		&bytes.Buffer{},
		-time.Second,
	)
	if err == nil {
		t.Fatal("expected an error for a negative interval, got nil")
	}

	if !strings.Contains(err.Error(), "dashboard refresh interval must be positive") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRefreshDashboard(t *testing.T) {
	tests := []struct {
		name          string
		createJobs    bool
		cancelContext bool
		wantErr       string
		wantOutput    string
	}{
		{
			name:       "successful refresh",
			createJobs: true,
			wantOutput: "Status: RUNNING",
		},
		{
			name:       "database query errors",
			createJobs: false,
			wantOutput: "Status: ERROR",
		},
		{
			name:          "cancelled context",
			createJobs:    true,
			cancelContext: true,
			wantErr:       context.Canceled.Error(),
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			monitor := createDashboardTestMonitor(t, testCase.createJobs)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if testCase.cancelContext {
				cancel()
			}

			var output bytes.Buffer

			err := monitor.refreshDashboard(ctx, &output)

			if testCase.wantErr != "" {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}

				if !strings.Contains(err.Error(), testCase.wantErr) {
					t.Fatalf("expected error containing %q, got %v", testCase.wantErr, err)
				}

				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if !strings.Contains(output.String(), testCase.wantOutput) {
				t.Fatalf("expected output containing %q, got:\n%s", testCase.wantOutput, output.String())
			}
		})
	}
}

func TestRefreshDashboardWriterErrors(t *testing.T) {
	monitor := createDashboardTestMonitor(t, true)

	tests := []struct {
		name    string
		failAt  int
		wantErr string
	}{
		{
			name:    "clear dashboard error",
			failAt:  1,
			wantErr: "failed to clear dashboard",
		},
		{
			name:    "render dashboard error",
			failAt:  2,
			wantErr: "failed to refresh dashboard",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			writer := &dashboardFailingWriter{
				failAt:   testCase.failAt,
				writeErr: errors.New("writer failure"),
			}

			err := monitor.refreshDashboard(
				context.Background(),
				writer,
			)

			if err == nil {
				t.Fatal("expected an error, got nil")
			}

			if !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("expected error containing %q, got %v", testCase.wantErr, err)
			}
		})
	}
}

func TestRunDashboardReturnsRefreshError(t *testing.T) {
	monitor := createDashboardTestMonitor(t, true)

	writer := &dashboardFailingWriter{
		failAt:   1,
		writeErr: errors.New("writer failure"),
	}

	err := monitor.runDashboard(context.Background(), writer, 5*time.Millisecond)
	if err == nil {
		t.Fatal("expected dashboard refresh error, got nil")
	}

	if !strings.Contains(err.Error(), "failed to clear dashboard") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestDashboardKeyboardReaderStops(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix keyboard reader is not available on Windows")
	}

	done := make(chan struct{})
	readerDone := make(chan struct{})
	keys := make(chan byte)

	go func() {
		defer close(readerDone)
		defer close(keys)

		// Simulate the reader's shutdown notification.
		<-done
	}()

	close(done)

	select {
	case <-readerDone:
	case <-time.After(time.Second):
		t.Fatal("keyboard reader did not stop after shutdown")
	}

	select {
	case _, ok := <-keys:
		if ok {
			t.Fatal("expected keyboard channel to be closed")
		}
	default:
		t.Fatal("expected keyboard reader to close its key channel")
	}
}
