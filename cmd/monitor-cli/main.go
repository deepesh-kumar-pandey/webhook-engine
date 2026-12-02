package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	monitorpkg "github.com/deepesh-kumar-pandey/webhook-engine/cmd/monitor"
)

type dashboardMonitor interface {
	RunDashboard(ctx context.Context, writer io.Writer) error
	Close() error
}

var (
	newMonitor = func(ctx context.Context, cfg monitorpkg.Config) (dashboardMonitor, error) {
		return monitorpkg.New(ctx, cfg)
	}

	notifyContext           = signal.NotifyContext
	monitorOutput io.Writer = os.Stdout
)

func main() {
	if err := run(); err != nil {
		log.Printf("monitor stopped: %v", err)
		os.Exit(1)
	}
}

func run() error {
	databasePath := flagDatabasePath()

	ctx, stop := notifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	monitor, err := newMonitor(ctx, monitorpkg.Config{
		DatabasePath: databasePath,
		BusyTimeout:  5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("failed to initialize monitor: %w", err)
	}

	defer func() {
		if err := monitor.Close(); err != nil {
			log.Printf("failed to close monitor: %v", err)
		}
	}()

	log.Println("starting webhook engine monitor")

	if err := monitor.RunDashboard(ctx, monitorOutput); err != nil {
		if ctx.Err() != nil {
			log.Println("monitor shutdown complete")
			return nil
		}

		return fmt.Errorf("dashboard failed: %w", err)
	}

	return nil
}

func flagDatabasePath() string {
	databasePath := "webhook.db"

	if len(os.Args) > 1 {
		databasePath = os.Args[1]
	}

	return databasePath
}
