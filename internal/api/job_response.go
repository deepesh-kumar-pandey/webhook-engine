package api

import (
	"encoding/json"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

func toJobResponse(job *jobpkg.Job) JobResponse {
	return JobResponse{
		ID:             job.ID,
		TargetURL:      job.TargetURL,
		Payload:        json.RawMessage(job.Payload),
		IdempotencyKey: job.IdempotencyKey,
		Status:         job.Status,
		Attempts:       job.Attempts,
		MaxAttempts:    job.MaxAttempts,
		NextAttemptAt:  job.NextAttemptAt,
		LockedUntil:    job.LockedUntil,
		LastError:      job.LastError,
		CreatedAt:      job.CreatedAt,
		UpdatedAt:      job.UpdatedAt,
	}
}
