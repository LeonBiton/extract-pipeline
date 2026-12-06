package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
)

const (
	maxRequestBodyBytes = 1 << 20
	publishTimeout      = 5 * time.Second
)

var errTrailingData = errors.New("unexpected data after JSON object")

type JobPublisher interface {
	PublishJob(ctx context.Context, id uuid.UUID) error
}

type Handler struct {
	store     *Store
	publisher JobPublisher
}

func NewHandler(store *Store, publisher JobPublisher) http.Handler {
	h := &Handler{store: store, publisher: publisher}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", h.createJob)
	mux.HandleFunc("GET /jobs/{id}", h.getJob)
	return mux
}

type createJobRequest struct {
	Text string `json:"text"`
}

func decodeCreateJobRequest(body io.Reader) (createJobRequest, error) {
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()

	var req createJobRequest
	if err := decoder.Decode(&req); err != nil {
		return createJobRequest{}, err
	}

	_, err := decoder.Token()
	if errors.Is(err, io.EOF) {
		return req, nil
	}
	if err == nil {
		err = errTrailingData
	}
	return createJobRequest{}, err
}

func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)

	req, err := decodeCreateJobRequest(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "body must be a JSON object with only a text field")
		return
	}

	text := NormalizeText(req.Text)
	if text == "" {
		writeError(w, http.StatusBadRequest, "text must not be empty")
		return
	}

	ref, created, err := h.store.CreateOrGet(r.Context(), text)
	if err != nil {
		slog.Error("create job", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	if !created {
		writeJSON(w, http.StatusOK, ref)
		return
	}

	// The job is already saved, so a client disconnect mustn't skip publishing.
	publishCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), publishTimeout)
	defer cancel()
	if err := h.publisher.PublishJob(publishCtx, ref.ID); err != nil {
		slog.Error("publish job", "id", ref.ID, "err", err)
	}
	w.Header().Set("Location", "/jobs/"+ref.ID.String())
	writeJSON(w, http.StatusCreated, ref)
}

func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}

	job, err := h.store.Get(r.Context(), id)
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		slog.Error("get job", "id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Error("write response", "err", err)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
