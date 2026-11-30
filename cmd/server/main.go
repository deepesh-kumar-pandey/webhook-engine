package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	apipkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/api"
	deliverypkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/delivery"
	sqlitepkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/repository/sqlite"
	workerpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	if err := run(ctx); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}

func run(ctx context.Context) error {
	cfg := defaultConfig()

	db, err := openDatabase(ctx, cfg.DatabaseConfig)
	if err != nil {
		return fmt.Errorf("failed to initialize database: %w", err)
	}

	defer func() {
		if err := db.Close(); err != nil {
			log.Printf("failed to close database: %v", err)
		}
	}()

	if err := runMigrations(ctx, db.WriteDB); err != nil {
		return fmt.Errorf("failed to run database migrations: %w", err)
	}

	repository := sqlitepkg.NewJobRepository(db)
	delivery := deliverypkg.NewHTTPDelivery()
	jobWorker := workerpkg.NewWorker(repository, delivery)

	webhookHandler := apipkg.NewWebhookHandler(
		repository,
		cfg.MaxAttempts,
	)

	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)

	server := newServer(
		webhookHandler,
		jobHandler,
		jobListHandler,
		jobRetryHandler,
		db.ReadDB,
		cfg.ServerAddress,
	)

	serverErrors := make(chan error, 1)

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)

		log.Println("starting background worker")

		if err := jobWorker.Run(workerCtx, 10, time.Second); err != nil {
			log.Printf("background worker stopped: %v", err)
		}
	}()

	defer func() {
		cancelWorker()
		<-workerDone
	}()

	go func() {
		log.Printf("HTTP server listening on %s", cfg.ServerAddress)
		serverErrors <- listenAndServe(server)
	}()

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server failed: %w", err)
		}

	case <-ctx.Done():
		log.Println("shutting down HTTP server")

		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			cfg.ShutdownTimeout,
		)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("failed to shut down HTTP server: %w", err)
		}

		if err := <-serverErrors; !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server stopped unexpectedly: %w", err)
		}
	}

	return nil
}

func newServer(
	webhookHandler http.Handler,
	jobHandler http.Handler,
	jobListHandler http.Handler,
	jobRetryHandler http.Handler,
	db *sql.DB,
	address string,
) *http.Server {
	mux := http.NewServeMux()

	mux.Handle("/webhooks", webhookHandler)
	mux.Handle("GET /jobs", jobListHandler)
	mux.Handle("GET /jobs/{id}", jobHandler)
	mux.Handle("POST /jobs/{id}/retry", jobRetryHandler)
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/ready", readyHandler(db))

	return &http.Server{
		Addr:              address,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}
