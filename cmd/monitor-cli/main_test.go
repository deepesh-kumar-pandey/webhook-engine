package main

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	monitorpkg "github.com/deepesh-kumar-pandey/webhook-engine/cmd/monitor"
)

type mockMonitor struct {
	dashboardErr error
	closeErr     error
	closeCalled  bool
	runCalled    bool
}

func (m *mockMonitor) RunDashboard(ctx context.Context, writer io.Writer) error {
	m.runCalled = true
	return m.dashboardErr
}

func (m *mockMonitor) Close() error {
	m.closeCalled = true
	return m.closeErr
}

func restoreDependencies(t *testing.T) {
	t.Helper()

	originalNewMonitor := newMonitor
	originalNotifyContext := notifyContext
	originalMonitorOutput := monitorOutput
	originalArgs := os.Args

	t.Cleanup(func() {
		newMonitor = originalNewMonitor
		notifyContext = originalNotifyContext
		monitorOutput = originalMonitorOutput
		os.Args = originalArgs
	})
}

func TestRunInitializationError(t *testing.T) {
	restoreDependencies(t)

	expectedErr := errors.New("database initialization failed")

	newMonitor = func(ctx context.Context, cfg monitorpkg.Config) (dashboardMonitor, error) {
		return nil, expectedErr
	}

	os.Args = []string{"webhook-monitor"}

	err := run()

	if err == nil {
		t.Fatal("expected initialization error")
	}

	if !strings.Contains(err.Error(), "failed to initialize monitor") {
		t.Fatalf("unexpected error: %v", err)
	}

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected wrapped initialization error, got %v", err)
	}
}

func TestRunGracefulShutdown(t *testing.T) {
	restoreDependencies(t)

	mock := &mockMonitor{
		dashboardErr: context.Canceled,
	}

	newMonitor = func(ctx context.Context, cfg monitorpkg.Config) (dashboardMonitor, error) {
		return mock, nil
	}

	notifyContext = func(parent context.Context, signals ...os.Signal) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(parent)
		cancel()
		return ctx, func() {}
	}

	os.Args = []string{"webhook-monitor"}

	err := run()

	if err != nil {
		t.Fatalf("expected graceful shutdown, got %v", err)
	}

	if !mock.runCalled {
		t.Fatal("expected dashboard to run")
	}

	if !mock.closeCalled {
		t.Fatal("expected monitor to close")
	}
}

func TestRunDashboardError(t *testing.T) {
	restoreDependencies(t)

	expectedErr := errors.New("dashboard rendering failed")

	mock := &mockMonitor{
		dashboardErr: expectedErr,
	}

	newMonitor = func(ctx context.Context, cfg monitorpkg.Config) (dashboardMonitor, error) {
		return mock, nil
	}

	notifyContext = func(parent context.Context, signals ...os.Signal) (context.Context, context.CancelFunc) {
		return context.WithCancel(parent)
	}

	os.Args = []string{"webhook-monitor"}

	err := run()

	if err == nil {
		t.Fatal("expected dashboard error")
	}

	if !strings.Contains(err.Error(), "dashboard failed") {
		t.Fatalf("unexpected error: %v", err)
	}

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected wrapped dashboard error, got %v", err)
	}

	if !mock.closeCalled {
		t.Fatal("expected monitor to close after dashboard error")
	}
}

func TestRunCloseError(t *testing.T) {
	restoreDependencies(t)

	mock := &mockMonitor{
		closeErr: errors.New("close failed"),
	}

	newMonitor = func(ctx context.Context, cfg monitorpkg.Config) (dashboardMonitor, error) {
		return mock, nil
	}

	notifyContext = func(parent context.Context, signals ...os.Signal) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(parent)
		cancel()
		return ctx, func() {}
	}

	mock.dashboardErr = context.Canceled
	os.Args = []string{"webhook-monitor"}

	err := run()

	if err != nil {
		t.Fatalf("expected graceful shutdown despite close error, got %v", err)
	}

	if !mock.closeCalled {
		t.Fatal("expected monitor Close to be called")
	}
}

func TestFlagDatabasePath(t *testing.T) {
	originalArgs := os.Args
	defer func() {
		os.Args = originalArgs
	}()

	t.Run("default path", func(t *testing.T) {
		os.Args = []string{"webhook-monitor"}

		if got := flagDatabasePath(); got != "webhook.db" {
			t.Fatalf("expected webhook.db, got %q", got)
		}
	})

	t.Run("custom path", func(t *testing.T) {
		os.Args = []string{"webhook-monitor", "./data/custom.db"}

		if got := flagDatabasePath(); got != "./data/custom.db" {
			t.Fatalf("expected custom database path, got %q", got)
		}
	})
}
