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

type JobRetryRepository interface {
	GetByID(ctx context.Context, id string) (*jobpkg.Job, error)
	Update(ctx context.Context, job *jobpkg.Job) error
}

type JobRetryHandler struct {
	repository JobRetryRepository
}

func NewJobRetryHandler(repository JobRetryRepository) *JobRetryHandler {
	return &JobRetryHandler{
		repository: repository,
	}
}

func (h *JobRetryHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := r.PathValue("id")
	if id == "" {
		http.Error(w, "missing job ID", http.StatusBadRequest)
		return
	}

	job, err := h.repository.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "job not found", http.StatusNotFound)
			return
		}

		http.Error(w, "failed to retrieve job", http.StatusInternalServerError)
		return
	}

	if job == nil {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	if job.Status != jobpkg.StatusDeadLetter {
		http.Error(w, "only dead-letter jobs can be retried", http.StatusConflict)
		return
	}

	now := time.Now().UTC()

	job.Status = jobpkg.StatusPending
	job.Attempts = 0
	job.NextAttemptAt = now
	job.LockedUntil = nil
	job.LastError = ""
	job.UpdatedAt = now

	if err := h.repository.Update(r.Context(), job); err != nil {
		http.Error(w, "failed to retry job", http.StatusInternalServerError)
		return
	}

	response := toJobResponse(job)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	if err := json.NewEncoder(w).Encode(response); err != nil {
		return
	}
}
