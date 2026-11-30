package api

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

type mockJobRetryRepository struct {
	existingJob *jobpkg.Job
	lookupErr   error
	updateErr   error
	updatedJob  *jobpkg.Job
}

func (m *mockJobRetryRepository) GetByID(ctx context.Context, id string) (*jobpkg.Job, error) {
	return m.existingJob, m.lookupErr
}

func (m *mockJobRetryRepository) Update(ctx context.Context, job *jobpkg.Job) error {
	m.updatedJob = job
	return m.updateErr
}

func newRetryTestJob() *jobpkg.Job {
	return &jobpkg.Job{
		ID:             "test-job-id",
		TargetURL:      "https://example.com/webhook",
		Payload:        []byte(`{"event":"test"}`),
		IdempotencyKey: "test-key",
		Status:         jobpkg.StatusDeadLetter,
		Attempts:       3,
		MaxAttempts:    3,
		NextAttemptAt:  time.Now().Add(time.Hour),
		LastError:      "delivery failed",
		CreatedAt:      time.Now().Add(-time.Hour),
		UpdatedAt:      time.Now(),
	}
}

type failingResponseWriter struct {
	header http.Header
}

func (w *failingResponseWriter) Header() http.Header {
	return w.header
}

func (w *failingResponseWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failure")
}

func (w *failingResponseWriter) WriteHeader(int) {}

func TestJobRetryHandler(t *testing.T) {
	tests := []struct {
		name           string
		method         string
		id             string
		existingJob    *jobpkg.Job
		lookupErr      error
		updateErr      error
		expectedStatus int
	}{
		{
			name:           "successful retry",
			method:         http.MethodPost,
			id:             "test-job-id",
			existingJob:    newRetryTestJob(),
			expectedStatus: http.StatusOK,
		},
		{
			name:           "method not allowed",
			method:         http.MethodGet,
			id:             "test-job-id",
			existingJob:    newRetryTestJob(),
			expectedStatus: http.StatusMethodNotAllowed,
		},
		{
			name:           "missing job ID",
			method:         http.MethodPost,
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "job not found",
			method:         http.MethodPost,
			id:             "test-job-id",
			lookupErr:      sql.ErrNoRows,
			expectedStatus: http.StatusNotFound,
		},
		{
			name:           "repository lookup error",
			method:         http.MethodPost,
			id:             "test-job-id",
			lookupErr:      errors.New("database failure"),
			expectedStatus: http.StatusInternalServerError,
		},
		{
			name:           "nil job",
			method:         http.MethodPost,
			id:             "test-job-id",
			expectedStatus: http.StatusNotFound,
		},
		{
			name:   "job is not dead letter",
			method: http.MethodPost,
			id:     "test-job-id",
			existingJob: func() *jobpkg.Job {
				job := newRetryTestJob()
				job.Status = jobpkg.StatusPending
				return job
			}(),
			expectedStatus: http.StatusConflict,
		},
		{
			name:           "update error",
			method:         http.MethodPost,
			id:             "test-job-id",
			existingJob:    newRetryTestJob(),
			updateErr:      errors.New("database update failure"),
			expectedStatus: http.StatusInternalServerError,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			repository := &mockJobRetryRepository{
				existingJob: testCase.existingJob,
				lookupErr:   testCase.lookupErr,
				updateErr:   testCase.updateErr,
			}

			handler := NewJobRetryHandler(repository)

			request := httptest.NewRequest(
				testCase.method,
				"/jobs/"+testCase.id+"/retry",
				nil,
			)

			if testCase.id != "" {
				request.SetPathValue("id", testCase.id)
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

			if testCase.name == "successful retry" {
				if repository.updatedJob == nil {
					t.Fatal("expected job to be updated")
				}

				updatedJob := repository.updatedJob

				if updatedJob.Status != jobpkg.StatusPending {
					t.Errorf("expected pending status, got %s", updatedJob.Status)
				}

				if updatedJob.Attempts != 0 {
					t.Errorf("expected attempts to be 0, got %d", updatedJob.Attempts)
				}

				if updatedJob.LastError != "" {
					t.Errorf("expected empty last error, got %q", updatedJob.LastError)
				}

				if updatedJob.LockedUntil != nil {
					t.Error("expected locked until to be nil")
				}

				if time.Since(updatedJob.NextAttemptAt) > time.Second {
					t.Error("expected next attempt time to be approximately now")
				}

				if time.Since(updatedJob.UpdatedAt) > time.Second {
					t.Error("expected updated at to be approximately now")
				}

				if !strings.Contains(recorder.Header().Get("Content-Type"), "application/json") {
					t.Error("expected application/json content type")
				}

				if recorder.Body.Len() == 0 {
					t.Error("expected JSON response body")
				}
			}

			if testCase.name == "update error" && repository.updatedJob == nil {
				t.Error("expected Update to be called")
			}
		})
	}
}

func TestJobRetryHandlerResponseWriteError(t *testing.T) {
	repository := &mockJobRetryRepository{
		existingJob: newRetryTestJob(),
	}

	handler := NewJobRetryHandler(repository)

	request := httptest.NewRequest(
		http.MethodPost,
		"/jobs/test-job-id/retry",
		nil,
	)
	request.SetPathValue("id", "test-job-id")

	writer := &failingResponseWriter{
		header: make(http.Header),
	}

	handler.ServeHTTP(writer, request)

	if repository.updatedJob == nil {
		t.Fatal("expected job to be updated")
	}
}
