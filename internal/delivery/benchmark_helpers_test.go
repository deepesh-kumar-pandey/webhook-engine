package delivery

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"time"

	apipkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/api"
	databasepkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/database"
	sqlitepkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/repository/sqlite"
	workerpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/worker"
)

type benchmarkTB interface {
	Helper()
	TempDir() string
	Cleanup(func())
	Fatalf(format string, args ...any)
	Errorf(format string, args ...any)
}

type benchmarkEnvironment struct {
	db         *databasepkg.SQLite
	repository *sqlitepkg.JobRepository
	handler    http.Handler
	worker     *workerpkg.Worker
	receiver   *httptest.Server
	deliveries atomic.Int64
}

func newBenchmarkEnvironment(t benchmarkTB) *benchmarkEnvironment {
	t.Helper()

	ctx := context.Background()
	environment := &benchmarkEnvironment{}

	environment.receiver = httptest.NewServer(
		http.HandlerFunc(func(
			writer http.ResponseWriter,
			request *http.Request,
		) {
			environment.deliveries.Add(1)
			writer.WriteHeader(http.StatusNoContent)
		}),
	)

	t.Cleanup(environment.receiver.Close)

	cfg := databasepkg.Config{
		Path:                filepath.Join(t.TempDir(), "benchmark.db"),
		MaxReadConnections:  4,
		MaxWriteConnections: 1,
		BusyTimeout:         5 * time.Second,
	}

	db, err := databasepkg.NewSQLite(ctx, cfg)
	if err != nil {
		t.Fatalf("failed to initialize benchmark database: %v", err)
	}

	environment.db = db

	t.Cleanup(func() {
		if err := environment.db.Close(); err != nil {
			t.Errorf("failed to close benchmark database: %v", err)
		}
	})

	if err := databasepkg.RunMigrations(ctx, db.WriteDB); err != nil {
		t.Fatalf("failed to run benchmark migrations: %v", err)
	}

	environment.repository = sqlitepkg.NewJobRepository(db)

	httpClient := &http.Client{
		Timeout: 10 * time.Second,
	}

	webhookDelivery := newHTTPDeliveryWithClient(httpClient)

	webhookHandler := apipkg.NewWebhookHandler(
		environment.repository,
		5,
	)

	environment.handler = webhookHandler
	environment.worker = workerpkg.NewWorker(
		environment.repository,
		webhookDelivery,
	)

	return environment
}
