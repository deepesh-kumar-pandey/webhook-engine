package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	jobpkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/job"
	repositorypkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/repository"
)

type JobRepository interface {
	Create(ctx context.Context, job *jobpkg.Job) error
	GetByIdempotencyKey(ctx context.Context, key string) (*jobpkg.Job, error)
}

type WebhookHandler struct {
	repository  JobRepository
	maxAttempts int
}

type CreateWebhookRequest struct {
	TargetURL string          `json:"target_url"`
	Payload   json.RawMessage `json:"payload"`
}

type CreateWebhookResponse struct {
	JobID string `json:"job_id"`
}

func NewWebhookHandler(repository JobRepository, maxAttempts int) *WebhookHandler {
	return &WebhookHandler{
		repository:  repository,
		maxAttempts: maxAttempts,
	}
}

func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var request CreateWebhookRequest

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&request); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idempotencyKey == "" {
		http.Error(w, "Idempotency-Key header is required", http.StatusBadRequest)
		return
	}

	if len(request.Payload) == 0 || string(request.Payload) == "null" {
		http.Error(w, "payload is required", http.StatusBadRequest)
		return
	}

	now := time.Now()

	newJob := &jobpkg.Job{
		ID:             uuid.NewString(),
		TargetURL:      request.TargetURL,
		Payload:        request.Payload,
		IdempotencyKey: idempotencyKey,
		Status:         jobpkg.StatusPending,
		Attempts:       0,
		MaxAttempts:    h.maxAttempts,
		NextAttemptAt:  now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	if err := newJob.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	err := h.repository.Create(r.Context(), newJob)

	if errors.Is(err, repositorypkg.ErrDuplicateIdempotencyKey) {
		existingJob, lookupErr := h.repository.GetByIdempotencyKey(
			r.Context(),
			idempotencyKey,
		)
		if lookupErr != nil {
			http.Error(w, "failed to retrieve existing webhook job", http.StatusInternalServerError)
			return
		}

		if existingJob == nil {
			http.Error(w, "failed to retrieve existing webhook job", http.StatusInternalServerError)
			return
		}

		writeJSON(w, http.StatusOK, CreateWebhookResponse{
			JobID: existingJob.ID,
		})
		return
	}

	if err != nil {
		http.Error(w, "failed to create webhook job", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusAccepted, CreateWebhookResponse{
		JobID: newJob.ID,
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
