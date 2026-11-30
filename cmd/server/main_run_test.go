package main

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"testing"

	databasepkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/database"
	_ "modernc.org/sqlite"
)

func TestRunDatabaseInitializationFailure(t *testing.T) {
	expectedErr := errors.New("database initialization failed")

	originalOpenDatabase := openDatabase

	openDatabase = func(
		ctx context.Context,
		cfg databasepkg.Config,
	) (*databasepkg.SQLite, error) {
		return nil, expectedErr
	}

	t.Cleanup(func() {
		openDatabase = originalOpenDatabase
	})

	err := run(context.Background())

	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	if !errors.Is(err, expectedErr) {
		t.Errorf("expected wrapped error %v, got %v", expectedErr, err)
	}

	if !strings.Contains(err.Error(), "failed to initialize database") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestRunMigrationFailure(t *testing.T) {
	expectedErr := errors.New("migration failed")

	readDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("failed to open read database: %v", err)
	}

	writeDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		readDB.Close()
		t.Fatalf("failed to open write database: %v", err)
	}

	db := &databasepkg.SQLite{
		ReadDB:  readDB,
		WriteDB: writeDB,
	}

	originalOpenDatabase := openDatabase
	originalRunMigrations := runMigrations

	openDatabase = func(
		ctx context.Context,
		cfg databasepkg.Config,
	) (*databasepkg.SQLite, error) {
		return db, nil
	}

	migrationCalled := false

	runMigrations = func(ctx context.Context, database *sql.DB) error {
		migrationCalled = true
		return expectedErr
	}

	t.Cleanup(func() {
		openDatabase = originalOpenDatabase
		runMigrations = originalRunMigrations
	})

	err = run(context.Background())

	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	if !errors.Is(err, expectedErr) {
		t.Errorf("expected wrapped error %v, got %v", expectedErr, err)
	}

	if !migrationCalled {
		t.Error("expected migrations to be called")
	}

	if err := db.ReadDB.Ping(); err == nil {
		t.Error("expected read database to be closed")
	}

	if err := db.WriteDB.Ping(); err == nil {
		t.Error("expected write database to be closed")
	}
}

func TestRunHTTPServerFailure(t *testing.T) {
	expectedErr := errors.New("HTTP server startup failed")

	readDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("failed to open read database: %v", err)
	}

	writeDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		readDB.Close()
		t.Fatalf("failed to open write database: %v", err)
	}

	db := &databasepkg.SQLite{
		ReadDB:  readDB,
		WriteDB: writeDB,
	}

	originalOpenDatabase := openDatabase
	originalRunMigrations := runMigrations
	originalListenAndServe := listenAndServe

	openDatabase = func(
		ctx context.Context,
		cfg databasepkg.Config,
	) (*databasepkg.SQLite, error) {
		return db, nil
	}

	runMigrations = func(ctx context.Context, database *sql.DB) error {
		return nil
	}

	listenAndServe = func(server *http.Server) error {
		return expectedErr
	}

	t.Cleanup(func() {
		openDatabase = originalOpenDatabase
		runMigrations = originalRunMigrations
		listenAndServe = originalListenAndServe
	})

	err = run(context.Background())

	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	if !errors.Is(err, expectedErr) {
		t.Errorf("expected wrapped error %v, got %v", expectedErr, err)
	}

	if !strings.Contains(err.Error(), "HTTP server failed") {
		t.Errorf("unexpected error message: %v", err)
	}

	if err := db.ReadDB.Ping(); err == nil {
		t.Error("expected read database to be closed")
	}

	if err := db.WriteDB.Ping(); err == nil {
		t.Error("expected write database to be closed")
	}
}

func TestRunGracefulShutdown(t *testing.T) {
	readDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("failed to open read database: %v", err)
	}

	writeDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		readDB.Close()
		t.Fatalf("failed to open write database: %v", err)
	}

	db := &databasepkg.SQLite{
		ReadDB:  readDB,
		WriteDB: writeDB,
	}

	originalOpenDatabase := openDatabase
	originalRunMigrations := runMigrations
	originalListenAndServe := listenAndServe

	openDatabase = func(
		ctx context.Context,
		cfg databasepkg.Config,
	) (*databasepkg.SQLite, error) {
		return db, nil
	}

	runMigrations = func(ctx context.Context, database *sql.DB) error {
		return nil
	}

	serverStarted := make(chan struct{})
	shutdownStarted := make(chan struct{})

	listenAndServe = func(server *http.Server) error {
		server.RegisterOnShutdown(func() {
			close(shutdownStarted)
		})

		close(serverStarted)

		<-shutdownStarted

		return http.ErrServerClosed
	}

	t.Cleanup(func() {
		openDatabase = originalOpenDatabase
		runMigrations = originalRunMigrations
		listenAndServe = originalListenAndServe
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		<-serverStarted
		cancel()
	}()

	err = run(ctx)

	if err != nil {
		t.Fatalf("expected graceful shutdown, got error: %v", err)
	}

	if err := db.ReadDB.Ping(); err == nil {
		t.Error("expected read database to be closed")
	}

	if err := db.WriteDB.Ping(); err == nil {
		t.Error("expected write database to be closed")
	}
}
