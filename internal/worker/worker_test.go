package worker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

type mockJobRepository struct {
	jobs        []*jobpkg.Job
	updatedJob  *jobpkg.Job
	claimErr    error
	claimErrors []error
	updateErr   error
	claimLimit  int
	claimCalls  int
	onClaim     func(int)
}

func (m *mockJobRepository) Claim(
	ctx context.Context,
	limit int,
) ([]*jobpkg.Job, error) {
	m.claimLimit = limit
	m.claimCalls++

	if m.onClaim != nil {
		m.onClaim(m.claimCalls)
	}

	if m.claimCalls <= len(m.claimErrors) {
		if m.claimErrors[m.claimCalls-1] != nil {
			return nil, m.claimErrors[m.claimCalls-1]
		}
	}

	if m.claimErr != nil {
		return nil, m.claimErr
	}

	return m.jobs, nil
}

func (m *mockJobRepository) Update(
	ctx context.Context,
	job *jobpkg.Job,
) error {
	m.updatedJob = job

	return m.updateErr
}

type mockDelivery struct {
	err error
}

func (m *mockDelivery) Deliver(
	ctx context.Context,
	job *jobpkg.Job,
) error {
	return m.err
}

func newTestJob() *jobpkg.Job {
	return &jobpkg.Job{
		ID:             "job-123",
		TargetURL:      "https://example.com/webhook",
		Payload:        []byte(`{"event":"test"}`),
		IdempotencyKey: "key-123",
		Status:         jobpkg.StatusProcessing,
		Attempts:       0,
		MaxAttempts:    3,
		NextAttemptAt:  time.Now(),
	}
}

func TestProcessBatchSuccess(t *testing.T) {
	ctx := context.Background()

	job := newTestJob()

	repository := &mockJobRepository{
		jobs: []*jobpkg.Job{job},
	}

	delivery := &mockDelivery{}

	worker := NewWorker(repository, delivery)

	processed, err := worker.ProcessBatch(ctx, 5)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if processed != 1 {
		t.Fatalf("expected 1 processed job, got %d", processed)
	}

	if repository.claimLimit != 5 {
		t.Fatalf("expected claim limit 5, got %d", repository.claimLimit)
	}

	if job.Status != jobpkg.StatusSucceeded {
		t.Fatalf("expected succeeded status, got %s", job.Status)
	}

	if job.Attempts != 1 {
		t.Fatalf("expected 1 attempt, got %d", job.Attempts)
	}

	if job.LockedUntil != nil {
		t.Fatal("expected lease to be cleared")
	}

	if job.LastError != "" {
		t.Fatalf("expected empty last error, got %s", job.LastError)
	}

	if repository.updatedJob != job {
		t.Fatal("expected repository to update the processed job")
	}
}

func TestProcessBatchRetry(t *testing.T) {
	ctx := context.Background()

	job := newTestJob()
	deliveryErr := errors.New("connection timeout")

	repository := &mockJobRepository{
		jobs: []*jobpkg.Job{job},
	}

	delivery := &mockDelivery{
		err: deliveryErr,
	}

	worker := NewWorker(repository, delivery)

	before := time.Now()

	processed, err := worker.ProcessBatch(ctx, 5)

	after := time.Now()

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if processed != 1 {
		t.Fatalf("expected 1 processed job, got %d", processed)
	}

	if job.Status != jobpkg.StatusPending {
		t.Fatalf("expected pending status, got %s", job.Status)
	}

	if job.Attempts != 1 {
		t.Fatalf("expected 1 attempt, got %d", job.Attempts)
	}

	if job.LastError != deliveryErr.Error() {
		t.Fatalf("expected error %q, got %q", deliveryErr.Error(), job.LastError)
	}

	if job.LockedUntil != nil {
		t.Fatal("expected lease to be cleared")
	}

	if job.NextAttemptAt.Before(before) || job.NextAttemptAt.After(after.Add(baseRetryDelay)) {
		t.Fatalf("retry time is outside expected range: %v", job.NextAttemptAt)
	}

	if repository.updatedJob != job {
		t.Fatal("expected repository to update the processed job")
	}
}

func TestProcessBatchDeadLetter(t *testing.T) {
	ctx := context.Background()

	job := newTestJob()
	job.Attempts = 2

	repository := &mockJobRepository{
		jobs: []*jobpkg.Job{job},
	}

	delivery := &mockDelivery{
		err: errors.New("delivery failed"),
	}

	worker := NewWorker(repository, delivery)

	processed, err := worker.ProcessBatch(ctx, 5)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if processed != 1 {
		t.Fatalf("expected 1 processed job, got %d", processed)
	}

	if job.Status != jobpkg.StatusDeadLetter {
		t.Fatalf("expected dead letter status, got %s", job.Status)
	}

	if job.Attempts != job.MaxAttempts {
		t.Fatalf("expected %d attempts, got %d", job.MaxAttempts, job.Attempts)
	}

	if job.LockedUntil != nil {
		t.Fatal("expected lease to be cleared")
	}
}

func TestProcessBatchClaimError(t *testing.T) {
	ctx := context.Background()

	claimErr := errors.New("database unavailable")

	repository := &mockJobRepository{
		claimErr: claimErr,
	}

	delivery := &mockDelivery{}

	worker := NewWorker(repository, delivery)

	processed, err := worker.ProcessBatch(ctx, 5)

	if err == nil {
		t.Fatal("expected an error")
	}

	if !errors.Is(err, claimErr) {
		t.Fatalf("expected claim error %v, got %v", claimErr, err)
	}

	if processed != 0 {
		t.Fatalf("expected 0 processed jobs, got %d", processed)
	}
}

func TestProcessBatchUpdateError(t *testing.T) {
	ctx := context.Background()

	job := newTestJob()
	updateErr := errors.New("database update failed")

	repository := &mockJobRepository{
		jobs:      []*jobpkg.Job{job},
		updateErr: updateErr,
	}

	delivery := &mockDelivery{}

	worker := NewWorker(repository, delivery)

	processed, err := worker.ProcessBatch(ctx, 5)

	if err == nil {
		t.Fatal("expected an error")
	}

	if !errors.Is(err, updateErr) {
		t.Fatalf("expected update error %v, got %v", updateErr, err)
	}

	if !strings.Contains(err.Error(), job.ID) {
		t.Fatalf("expected error to contain job ID %s, got %v", job.ID, err)
	}

	if processed != 0 {
		t.Fatalf("expected 0 processed jobs, got %d", processed)
	}
}

func TestProcessBatchNilJob(t *testing.T) {
	ctx := context.Background()

	repository := &mockJobRepository{
		jobs: []*jobpkg.Job{nil},
	}

	delivery := &mockDelivery{}

	worker := NewWorker(repository, delivery)

	processed, err := worker.ProcessBatch(ctx, 5)

	if err == nil {
		t.Fatal("expected an error for nil job")
	}

	if processed != 0 {
		t.Fatalf("expected 0 processed jobs, got %d", processed)
	}
}

func TestRunStopsWhenContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repository := &mockJobRepository{
		onClaim: func(calls int) {
			if calls == 1 {
				cancel()
			}
		},
	}

	worker := NewWorker(repository, &mockDelivery{})

	err := worker.Run(ctx, 5, time.Hour)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if repository.claimCalls != 1 {
		t.Fatalf("expected 1 claim call, got %d", repository.claimCalls)
	}
}

func TestRunContinuesAfterBatchError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repository := &mockJobRepository{
		claimErrors: []error{
			errors.New("temporary database error"),
		},
		onClaim: func(calls int) {
			if calls == 2 {
				cancel()
			}
		},
	}

	worker := NewWorker(repository, &mockDelivery{})

	err := worker.Run(ctx, 5, time.Millisecond)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if repository.claimCalls != 2 {
		t.Fatalf("expected 2 claim calls, got %d", repository.claimCalls)
	}
}

func TestRunInvalidBatchSize(t *testing.T) {
	ctx := context.Background()

	worker := NewWorker(
		&mockJobRepository{},
		&mockDelivery{},
	)

	err := worker.Run(ctx, 0, time.Second)

	if err == nil {
		t.Fatal("expected an error for invalid batch size")
	}
}

func TestRunInvalidPollInterval(t *testing.T) {
	ctx := context.Background()

	worker := NewWorker(
		&mockJobRepository{},
		&mockDelivery{},
	)

	err := worker.Run(ctx, 5, 0)

	if err == nil {
		t.Fatal("expected an error for invalid poll interval")
	}
}
