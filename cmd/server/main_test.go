package main

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	apipkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/api"
	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
	repositorypkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/repository"
	_ "modernc.org/sqlite"
)

type mockJobRepository struct {
	job  *jobpkg.Job
	jobs []*jobpkg.Job
}

func (m *mockJobRepository) Create(
	ctx context.Context,
	job *jobpkg.Job,
) error {
	if m.job != nil && m.job.IdempotencyKey == job.IdempotencyKey {
		return repositorypkg.ErrDuplicateIdempotencyKey
	}

	m.job = job
	return nil
}

func (m *mockJobRepository) GetByIdempotencyKey(
	ctx context.Context,
	key string,
) (*jobpkg.Job, error) {
	if m.job != nil && m.job.IdempotencyKey == key {
		return m.job, nil
	}

	return nil, sql.ErrNoRows
}

func (m *mockJobRepository) GetByID(
	ctx context.Context,
	id string,
) (*jobpkg.Job, error) {
	if m.job != nil && m.job.ID == id {
		return m.job, nil
	}

	return nil, sql.ErrNoRows
}

func (m *mockJobRepository) List(
	ctx context.Context,
	limit int,
	offset int,
) ([]*jobpkg.Job, error) {
	if offset >= len(m.jobs) {
		return []*jobpkg.Job{}, nil
	}

	end := offset + limit
	if end > len(m.jobs) {
		end = len(m.jobs)
	}

	return m.jobs[offset:end], nil
}

func (m *mockJobRepository) Update(
	ctx context.Context,
	job *jobpkg.Job,
) error {
	if m.job == nil || m.job.ID != job.ID {
		return sql.ErrNoRows
	}

	m.job = job
	return nil
}

func setupTestServer(
	t *testing.T,
	webhookHandler http.Handler,
	jobHandler http.Handler,
	jobListHandler http.Handler,
	jobRetryHandler http.Handler,
) *http.Server {
	t.Helper()

	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("failed to close test database: %v", err)
		}
	})

	server := newServer(
		webhookHandler,
		jobHandler,
		jobListHandler,
		jobRetryHandler,
		db,
		":8080",
	)

	return server
}

func TestWebhookMethodNotAllowed(t *testing.T) {
	repository := &mockJobRepository{}
	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(http.MethodGet, "/webhooks", nil)
	response := httptest.NewRecorder()

	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected status %d, got %d", http.StatusMethodNotAllowed, response.Code)
	}
}

func TestWebhookInvalidJSON(t *testing.T) {
	repository := &mockJobRepository{}
	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(
		http.MethodPost,
		"/webhooks",
		strings.NewReader("{invalid json"),
	)
	request.Header.Set("Idempotency-Key", "test-key")

	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, response.Code)
	}
}

func TestWebhookSuccessfulRequest(t *testing.T) {
	repository := &mockJobRepository{}
	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	body := `{
		"target_url": "https://example.com/webhook",
		"payload": {
			"event": "order.created"
		}
	}`

	request := httptest.NewRequest(http.MethodPost, "/webhooks", strings.NewReader(body))
	request.Header.Set("Idempotency-Key", "order-123")

	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusAccepted {
		t.Fatalf("expected status %d, got %d", http.StatusAccepted, response.Code)
	}

	if repository.job == nil {
		t.Fatal("expected job to be created")
	}

	if repository.job.IdempotencyKey != "order-123" {
		t.Errorf("expected idempotency key order-123, got %s", repository.job.IdempotencyKey)
	}
}

func TestWebhookDuplicateRequest(t *testing.T) {
	existingJob := &jobpkg.Job{
		ID:             "existing-job-id",
		IdempotencyKey: "order-123",
	}

	repository := &mockJobRepository{job: existingJob}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	body := `{
		"target_url": "https://example.com/webhook",
		"payload": {
			"event": "order.created"
		}
	}`

	request := httptest.NewRequest(http.MethodPost, "/webhooks", strings.NewReader(body))
	request.Header.Set("Idempotency-Key", "order-123")

	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, response.Code)
	}

	if !strings.Contains(response.Body.String(), "existing-job-id") {
		t.Error("expected response to contain existing job ID")
	}
}

func TestGetJobSuccessfulRequest(t *testing.T) {
	now := time.Now().UTC()

	existingJob := &jobpkg.Job{
		ID:             "job-123",
		TargetURL:      "https://example.com/webhook",
		Payload:        []byte(`{"event":"order.created"}`),
		IdempotencyKey: "order-123",
		Status:         jobpkg.StatusPending,
		Attempts:       0,
		MaxAttempts:    5,
		NextAttemptAt:  now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	repository := &mockJobRepository{job: existingJob}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(http.MethodGet, "/jobs/job-123", nil)
	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, response.Code)
	}

	if !strings.Contains(response.Body.String(), `"id":"job-123"`) {
		t.Error("expected response to contain job ID")
	}

	if !strings.Contains(response.Body.String(), `"status":"pending"`) {
		t.Error("expected response to contain job status")
	}

	if !strings.Contains(response.Body.String(), `"event":"order.created"`) {
		t.Error("expected response to contain job payload")
	}
}

func TestGetJobNotFound(t *testing.T) {
	repository := &mockJobRepository{}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(http.MethodGet, "/jobs/unknown-job", nil)
	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusNotFound {
		t.Fatalf("expected status %d, got %d", http.StatusNotFound, response.Code)
	}
}

func TestGetJobsSuccessfulRequest(t *testing.T) {
	now := time.Now().UTC()

	repository := &mockJobRepository{
		jobs: []*jobpkg.Job{
			{
				ID:             "job-123",
				TargetURL:      "https://example.com/webhook",
				Payload:        []byte(`{"event":"order.created"}`),
				IdempotencyKey: "order-123",
				Status:         jobpkg.StatusPending,
				Attempts:       0,
				MaxAttempts:    5,
				NextAttemptAt:  now,
				CreatedAt:      now,
				UpdatedAt:      now,
			},
		},
	}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(http.MethodGet, "/jobs", nil)
	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, response.Code)
	}

	if !strings.Contains(response.Body.String(), `"id":"job-123"`) {
		t.Error("expected response to contain job ID")
	}

	if !strings.Contains(response.Body.String(), `"event":"order.created"`) {
		t.Error("expected response to contain job payload")
	}
}

func TestGetJobsWithPagination(t *testing.T) {
	now := time.Now().UTC()

	repository := &mockJobRepository{
		jobs: []*jobpkg.Job{
			{ID: "job-1", NextAttemptAt: now, CreatedAt: now, UpdatedAt: now},
			{ID: "job-2", NextAttemptAt: now, CreatedAt: now, UpdatedAt: now},
			{ID: "job-3", NextAttemptAt: now, CreatedAt: now, UpdatedAt: now},
		},
	}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(http.MethodGet, "/jobs?limit=1&offset=1", nil)
	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, response.Code)
	}

	if !strings.Contains(response.Body.String(), `"id":"job-2"`) {
		t.Error("expected response to contain the second job")
	}

	if strings.Contains(response.Body.String(), `"id":"job-1"`) {
		t.Error("response should not contain the first job")
	}
}

func TestRetryJobSuccessfulRequest(t *testing.T) {
	now := time.Now().UTC()

	existingJob := &jobpkg.Job{
		ID:             "job-123",
		TargetURL:      "https://example.com/webhook",
		Payload:        []byte(`{"event":"order.created"}`),
		IdempotencyKey: "order-123",
		Status:         jobpkg.StatusDeadLetter,
		Attempts:       5,
		MaxAttempts:    5,
		NextAttemptAt:  now,
		LastError:      "delivery failed",
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	repository := &mockJobRepository{job: existingJob}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(
		http.MethodPost,
		"/jobs/job-123/retry",
		nil,
	)

	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, response.Code)
	}

	if repository.job.Status != jobpkg.StatusPending {
		t.Errorf("expected pending status, got %s", repository.job.Status)
	}

	if repository.job.Attempts != 0 {
		t.Errorf("expected attempts 0, got %d", repository.job.Attempts)
	}

	if repository.job.LastError != "" {
		t.Errorf("expected empty last error, got %q", repository.job.LastError)
	}

	if !strings.Contains(response.Body.String(), `"id":"job-123"`) {
		t.Error("expected response to contain job ID")
	}
}

func TestRetryJobNotFound(t *testing.T) {
	repository := &mockJobRepository{}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(
		http.MethodPost,
		"/jobs/unknown-job/retry",
		nil,
	)

	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusNotFound {
		t.Fatalf("expected status %d, got %d", http.StatusNotFound, response.Code)
	}
}

func TestRetryJobConflict(t *testing.T) {
	existingJob := &jobpkg.Job{
		ID:             "job-123",
		IdempotencyKey: "order-123",
		Status:         jobpkg.StatusPending,
	}

	repository := &mockJobRepository{job: existingJob}

	webhookHandler := apipkg.NewWebhookHandler(repository, 5)
	jobHandler := apipkg.NewJobHandler(repository)
	jobListHandler := apipkg.NewJobListHandler(repository)
	jobRetryHandler := apipkg.NewJobRetryHandler(repository)
	server := setupTestServer(t, webhookHandler, jobHandler, jobListHandler, jobRetryHandler)

	request := httptest.NewRequest(
		http.MethodPost,
		"/jobs/job-123/retry",
		nil,
	)

	response := httptest.NewRecorder()
	server.Handler.ServeHTTP(response, request)

	if response.Code != http.StatusConflict {
		t.Fatalf("expected status %d, got %d", http.StatusConflict, response.Code)
	}
}
