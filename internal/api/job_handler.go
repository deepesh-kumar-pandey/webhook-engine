package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

type JobResponse struct {
	ID             string          `json:"id"`
	TargetURL      string          `json:"target_url"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
	Status         jobpkg.Status   `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	NextAttemptAt  time.Time       `json:"next_attempt_at"`
	LockedUntil    *time.Time      `json:"locked_until"`
	LastError      string          `json:"last_error"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

type JobLookupRepository interface {
	GetByID(ctx context.Context, id string) (*jobpkg.Job, error)
}

type JobHandler struct {
	repository JobLookupRepository
}

func NewJobHandler(repository JobLookupRepository) *JobHandler {
	return &JobHandler{
		repository: repository,
	}
}

func (h *JobHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := r.PathValue("id")
	if id == "" {
		http.Error(w, "job ID is required", http.StatusBadRequest)
		return
	}

	job, err := h.repository.GetByID(r.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	if err != nil || job == nil {
		http.Error(w, "failed to retrieve job", http.StatusInternalServerError)
		return
	}

	response := JobResponse{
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

	writeJSON(w, http.StatusOK, response)
}
