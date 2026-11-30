package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
)

const (
	defaultJobLimit = 20
	maxJobLimit     = 100
)

type JobListRepository interface {
	List(ctx context.Context, limit int, offset int) ([]*jobpkg.Job, error)
}

type JobListHandler struct {
	repository JobListRepository
}

func NewJobListHandler(repository JobListRepository) *JobListHandler {
	return &JobListHandler{
		repository: repository,
	}
}

func (h *JobListHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	limit := defaultJobLimit
	offset := 0

	if value := r.URL.Query().Get("limit"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 || parsed > maxJobLimit {
			http.Error(w, "limit must be between 1 and 100", http.StatusBadRequest)
			return
		}
		limit = parsed
	}

	if value := r.URL.Query().Get("offset"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 {
			http.Error(w, "offset must be a non-negative integer", http.StatusBadRequest)
			return
		}
		offset = parsed
	}

	jobs, err := h.repository.List(r.Context(), limit, offset)
	if err != nil {
		http.Error(w, "failed to retrieve jobs", http.StatusInternalServerError)
		return
	}

	responses := make([]JobResponse, 0, len(jobs))

	for _, job := range jobs {
		if job == nil {
			http.Error(w, "failed to retrieve jobs", http.StatusInternalServerError)
			return
		}

		responses = append(responses, JobResponse{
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
		})
	}

	writeJSON(w, http.StatusOK, responses)
}
