package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

type mockJobRepository struct {
	existingJob *jobpkg.Job
	lookupErr   error
	createErr   error
	createdJob  *jobpkg.Job
}

func (m *mockJobRepository) Create(ctx context.Context, job *jobpkg.Job) error {
	m.createdJob = job
	return m.createErr
}

func (m *mockJobRepository) GetByIdempotencyKey(ctx context.Context, key string) (*jobpkg.Job, error) {
	return m.existingJob, m.lookupErr
}

func TestServeHTTP(t *testing.T) {
	testCases := []struct {
		name           string
		method         string
		body           string
		idempotencyKey string
		repository     *mockJobRepository
		expectedStatus int
	}{
		{
			name:           "successful webhook creation",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{"event":"test"}}`,
			idempotencyKey: "key-123",
			repository: &mockJobRepository{
				lookupErr: sql.ErrNoRows,
			},
			expectedStatus: http.StatusAccepted,
		},
		{
			name:           "duplicate idempotency key",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{"event":"test"}}`,
			idempotencyKey: "key-123",
			repository: &mockJobRepository{
				existingJob: &jobpkg.Job{
					ID: "existing-job-id",
				},
			},
			expectedStatus: http.StatusOK,
		},
		{
			name:           "unsupported method",
			method:         http.MethodGet,
			body:           `{}`,
			idempotencyKey: "key-123",
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusMethodNotAllowed,
		},
		{
			name:           "invalid JSON",
			method:         http.MethodPost,
			body:           `{"target_url":`,
			idempotencyKey: "key-123",
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "unknown JSON field",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com","payload":{},"unknown":"value"}`,
			idempotencyKey: "key-123",
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "missing idempotency key",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{}}`,
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "whitespace-only idempotency key",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{}}`,
			idempotencyKey: "   ",
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "missing payload",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook"}`,
			idempotencyKey: "key-123",
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "null payload",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":null}`,
			idempotencyKey: "key-123",
			repository: &mockJobRepository{
				lookupErr: sql.ErrNoRows,
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "trailing JSON data",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{}} {}`,
			idempotencyKey: "key-123",
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "invalid target URL",
			method:         http.MethodPost,
			body:           `{"target_url":"invalid-url","payload":{}}`,
			idempotencyKey: "key-123",
			repository: &mockJobRepository{
				lookupErr: sql.ErrNoRows,
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "repository returns nil job without error",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{}}`,
			idempotencyKey: "key-123",
			repository:     &mockJobRepository{},
			expectedStatus: http.StatusInternalServerError,
		},
		{
			name:           "repository lookup error",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{}}`,
			idempotencyKey: "key-123",
			repository: &mockJobRepository{
				lookupErr: errors.New("database error"),
			},
			expectedStatus: http.StatusInternalServerError,
		},
		{
			name:           "repository creation error",
			method:         http.MethodPost,
			body:           `{"target_url":"https://example.com/webhook","payload":{}}`,
			idempotencyKey: "key-123",
			repository: &mockJobRepository{
				lookupErr: sql.ErrNoRows,
				createErr: errors.New("database error"),
			},
			expectedStatus: http.StatusInternalServerError,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			handler := NewWebhookHandler(testCase.repository, 3)

			request := httptest.NewRequest(
				testCase.method,
				"/webhooks",
				strings.NewReader(testCase.body),
			)

			if testCase.idempotencyKey != "" {
				request.Header.Set("Idempotency-Key", testCase.idempotencyKey)
			}

			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			if recorder.Code != testCase.expectedStatus {
				t.Fatalf(
					"expected status %d, got %d",
					testCase.expectedStatus,
					recorder.Code,
				)
			}

			switch testCase.name {
			case "successful webhook creation":
				if testCase.repository.createdJob == nil {
					t.Fatal("expected a job to be created")
				}

				createdJob := testCase.repository.createdJob

				if createdJob.TargetURL != "https://example.com/webhook" {
					t.Errorf("unexpected target URL: %s", createdJob.TargetURL)
				}

				if createdJob.IdempotencyKey != "key-123" {
					t.Errorf("unexpected idempotency key: %s", createdJob.IdempotencyKey)
				}

				if createdJob.Status != jobpkg.StatusPending {
					t.Errorf("unexpected job status: %s", createdJob.Status)
				}

				if createdJob.Attempts != 0 {
					t.Errorf("expected 0 attempts, got %d", createdJob.Attempts)
				}

				if createdJob.MaxAttempts != 3 {
					t.Errorf("expected 3 max attempts, got %d", createdJob.MaxAttempts)
				}

				var response CreateWebhookResponse
				if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
					t.Fatalf("failed to decode response: %v", err)
				}

				if response.JobID != createdJob.ID {
					t.Errorf("expected job ID %s, got %s", createdJob.ID, response.JobID)
				}

			case "duplicate idempotency key":
				if testCase.repository.createdJob != nil {
					t.Error("expected no new job to be created")
				}

				var response CreateWebhookResponse
				if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
					t.Fatalf("failed to decode response: %v", err)
				}

				if response.JobID != "existing-job-id" {
					t.Errorf("expected existing job ID, got %s", response.JobID)
				}

			case "repository lookup error", "repository creation error":
				if testCase.repository.createdJob != nil && testCase.name == "repository lookup error" {
					t.Error("expected no job to be created after lookup failure")
				}
			}
		})
	}
}
