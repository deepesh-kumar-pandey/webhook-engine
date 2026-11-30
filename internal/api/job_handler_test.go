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

type mockJobLookupRepository struct {
	job       *jobpkg.Job
	lookupErr error
	lookupID  string
}

func (m *mockJobLookupRepository) GetByID(
	ctx context.Context,
	id string,
) (*jobpkg.Job, error) {
	m.lookupID = id
	return m.job, m.lookupErr
}

type mockJobListRepository struct {
	jobs       []*jobpkg.Job
	listErr    error
	listLimit  int
	listOffset int
	listCalled bool
}

func (m *mockJobListRepository) List(
	ctx context.Context,
	limit int,
	offset int,
) ([]*jobpkg.Job, error) {
	m.listCalled = true
	m.listLimit = limit
	m.listOffset = offset

	return m.jobs, m.listErr
}

func TestJobHandler(t *testing.T) {
	now := time.Now().UTC()

	testCases := []struct {
		name           string
		method         string
		jobID          string
		repository     *mockJobLookupRepository
		expectedStatus int
	}{
		{
			name:   "successful job retrieval",
			method: http.MethodGet,
			jobID:  "job-123",
			repository: &mockJobLookupRepository{
				job: &jobpkg.Job{
					ID:             "job-123",
					TargetURL:      "https://example.com/webhook",
					Payload:        []byte(`{"event":"test"}`),
					IdempotencyKey: "key-123",
					Status:         jobpkg.StatusPending,
					Attempts:       1,
					MaxAttempts:    5,
					NextAttemptAt:  now,
					CreatedAt:      now,
					UpdatedAt:      now,
				},
			},
			expectedStatus: http.StatusOK,
		},
		{
			name:   "job not found",
			method: http.MethodGet,
			jobID:  "unknown-job",
			repository: &mockJobLookupRepository{
				lookupErr: sql.ErrNoRows,
			},
			expectedStatus: http.StatusNotFound,
		},
		{
			name:   "repository lookup error",
			method: http.MethodGet,
			jobID:  "job-123",
			repository: &mockJobLookupRepository{
				lookupErr: errors.New("database error"),
			},
			expectedStatus: http.StatusInternalServerError,
		},
		{
			name:           "repository returns nil job without error",
			method:         http.MethodGet,
			jobID:          "job-123",
			repository:     &mockJobLookupRepository{},
			expectedStatus: http.StatusInternalServerError,
		},
		{
			name:           "unsupported method",
			method:         http.MethodPost,
			jobID:          "job-123",
			repository:     &mockJobLookupRepository{},
			expectedStatus: http.StatusMethodNotAllowed,
		},
		{
			name:           "missing job ID",
			method:         http.MethodGet,
			repository:     &mockJobLookupRepository{},
			expectedStatus: http.StatusBadRequest,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			handler := NewJobHandler(testCase.repository)

			request := httptest.NewRequest(
				testCase.method,
				"/jobs/"+testCase.jobID,
				strings.NewReader(""),
			)

			if testCase.jobID != "" {
				request.SetPathValue("id", testCase.jobID)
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

			if testCase.name == "successful job retrieval" {
				if testCase.repository.lookupID != testCase.jobID {
					t.Errorf(
						"expected lookup ID %s, got %s",
						testCase.jobID,
						testCase.repository.lookupID,
					)
				}

				if !strings.Contains(recorder.Body.String(), `"id":"job-123"`) {
					t.Error("expected response to contain job ID")
				}

				if !strings.Contains(recorder.Body.String(), `"status":"pending"`) {
					t.Error("expected response to contain pending status")
				}

				if !strings.Contains(recorder.Body.String(), `"event":"test"`) {
					t.Error("expected response to contain job payload")
				}
			}
		})
	}
}

func TestJobListHandler(t *testing.T) {
	now := time.Now().UTC()

	testCases := []struct {
		name           string
		method         string
		query          string
		repository     *mockJobListRepository
		expectedStatus int
		expectedLimit  int
		expectedOffset int
	}{
		{
			name:   "successful listing",
			method: http.MethodGet,
			repository: &mockJobListRepository{
				jobs: []*jobpkg.Job{
					{
						ID:             "job-123",
						TargetURL:      "https://example.com/webhook",
						Payload:        []byte(`{"event":"test"}`),
						IdempotencyKey: "key-123",
						Status:         jobpkg.StatusPending,
						Attempts:       1,
						MaxAttempts:    5,
						NextAttemptAt:  now,
						CreatedAt:      now,
						UpdatedAt:      now,
					},
				},
			},
			expectedStatus: http.StatusOK,
			expectedLimit:  20,
			expectedOffset: 0,
		},
		{
			name:           "custom pagination",
			method:         http.MethodGet,
			query:          "?limit=10&offset=20",
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusOK,
			expectedLimit:  10,
			expectedOffset: 20,
		},
		{
			name:           "empty job list",
			method:         http.MethodGet,
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusOK,
			expectedLimit:  20,
			expectedOffset: 0,
		},
		{
			name:           "invalid limit",
			method:         http.MethodGet,
			query:          "?limit=abc",
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "zero limit",
			method:         http.MethodGet,
			query:          "?limit=0",
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "limit exceeds maximum",
			method:         http.MethodGet,
			query:          "?limit=101",
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "negative limit",
			method:         http.MethodGet,
			query:          "?limit=-1",
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "invalid offset",
			method:         http.MethodGet,
			query:          "?offset=abc",
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "negative offset",
			method:         http.MethodGet,
			query:          "?offset=-1",
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:   "repository error",
			method: http.MethodGet,
			repository: &mockJobListRepository{
				listErr: errors.New("database error"),
			},
			expectedStatus: http.StatusInternalServerError,
			expectedLimit:  20,
			expectedOffset: 0,
		},
		{
			name:   "nil job in result",
			method: http.MethodGet,
			repository: &mockJobListRepository{
				jobs: []*jobpkg.Job{nil},
			},
			expectedStatus: http.StatusInternalServerError,
			expectedLimit:  20,
			expectedOffset: 0,
		},
		{
			name:           "unsupported method",
			method:         http.MethodPost,
			repository:     &mockJobListRepository{},
			expectedStatus: http.StatusMethodNotAllowed,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			handler := NewJobListHandler(testCase.repository)

			request := httptest.NewRequest(
				testCase.method,
				"/jobs"+testCase.query,
				nil,
			)

			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			if recorder.Code != testCase.expectedStatus {
				t.Fatalf(
					"expected status %d, got %d",
					testCase.expectedStatus,
					recorder.Code,
				)
			}

			if testCase.expectedStatus == http.StatusBadRequest ||
				testCase.expectedStatus == http.StatusMethodNotAllowed {
				if testCase.repository.listCalled {
					t.Error("repository should not be called")
				}
				return
			}

			if !testCase.repository.listCalled {
				t.Fatal("expected repository to be called")
			}

			if testCase.repository.listLimit != testCase.expectedLimit {
				t.Errorf(
					"expected limit %d, got %d",
					testCase.expectedLimit,
					testCase.repository.listLimit,
				)
			}

			if testCase.repository.listOffset != testCase.expectedOffset {
				t.Errorf(
					"expected offset %d, got %d",
					testCase.expectedOffset,
					testCase.repository.listOffset,
				)
			}

			if testCase.name == "successful listing" {
				body := recorder.Body.String()

				if !strings.Contains(body, `"id":"job-123"`) {
					t.Error("expected response to contain job ID")
				}

				if !strings.Contains(body, `"event":"test"`) {
					t.Error("expected response to contain job payload")
				}
			}

			if testCase.name == "empty job list" {
				if strings.TrimSpace(recorder.Body.String()) != "[]" {
					t.Errorf(
						"expected empty JSON array, got %s",
						recorder.Body.String(),
					)
				}
			}
		})
	}
}
