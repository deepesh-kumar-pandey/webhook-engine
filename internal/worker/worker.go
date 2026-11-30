package worker

import (
	"context"
	"fmt"
	"log"
	"time"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

type JobRepository interface {
	Claim(ctx context.Context, limit int) ([]*jobpkg.Job, error)
	Update(ctx context.Context, job *jobpkg.Job) error
}

type Delivery interface {
	Deliver(ctx context.Context, job *jobpkg.Job) error
}

type Worker struct {
	repository JobRepository
	delivery   Delivery
}

func NewWorker(repository JobRepository, delivery Delivery) *Worker {
	return &Worker{
		repository: repository,
		delivery:   delivery,
	}
}

func (w *Worker) ProcessBatch(ctx context.Context, limit int) (int, error) {
	jobs, err := w.repository.Claim(ctx, limit)
	if err != nil {
		return 0, fmt.Errorf("failed to claim jobs: %w", err)
	}

	processed := 0

	for _, job := range jobs {
		if err := w.processJob(ctx, job); err != nil {
			return processed, err
		}

		processed++
	}

	return processed, nil
}

func (w *Worker) processJob(ctx context.Context, job *jobpkg.Job) error {
	if job == nil {
		return fmt.Errorf("claimed job cannot be nil")
	}

	job.Attempts++

	log.Printf(
		"processing job %s (attempt %d/%d)",
		job.ID,
		job.Attempts,
		job.MaxAttempts,
	)

	err := w.delivery.Deliver(ctx, job)
	now := time.Now()

	if err == nil {
		job.Status = jobpkg.StatusSucceeded
		job.LockedUntil = nil
		job.LastError = ""

		log.Printf("job %s delivered successfully", job.ID)
	} else {
		job.LastError = err.Error()
		job.LockedUntil = nil

		if job.Attempts >= job.MaxAttempts {
			job.Status = jobpkg.StatusDeadLetter

			log.Printf(
				"job %s moved to dead-letter queue: %v",
				job.ID,
				err,
			)
		} else {
			job.Status = jobpkg.StatusPending
			job.NextAttemptAt = now.Add(calculateRetryDelay(job.Attempts))

			log.Printf(
				"job %s delivery failed; scheduled for retry: %v",
				job.ID,
				err,
			)
		}
	}

	job.UpdatedAt = now

	if err := w.repository.Update(ctx, job); err != nil {
		return fmt.Errorf("failed to update job %s: %w", job.ID, err)
	}

	return nil
}

func (w *Worker) Run(
	ctx context.Context,
	batchSize int,
	pollInterval time.Duration,
) error {
	if ctx == nil {
		return fmt.Errorf("context cannot be nil")
	}

	if batchSize <= 0 {
		return fmt.Errorf("batch size must be greater than zero")
	}

	if pollInterval <= 0 {
		return fmt.Errorf("poll interval must be greater than zero")
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		_, err := w.ProcessBatch(ctx, batchSize)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			log.Printf("worker failed to process batch: %v", err)
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
