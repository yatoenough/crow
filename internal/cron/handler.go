package cron

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const maxBodyBytes = 1 << 20

// JobScheduler is what the handler needs to start running newly registered jobs.
type JobScheduler interface {
	Add(job Job) error
}

type Handler struct {
	store Store
	sched JobScheduler
	log   *slog.Logger
}

func NewHandler(store Store, sched JobScheduler, log *slog.Logger) *Handler {
	return &Handler{store: store, sched: sched, log: log}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /jobs", h.create)
	mux.HandleFunc("GET /jobs", h.list)
}

type createRequest struct {
	Name     string `json:"name"`
	Schedule string `json:"schedule"`
	Command  string `json:"command"`
}

func (h *Handler) create(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var req createRequest
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	req.Name = strings.TrimSpace(req.Name)
	req.Schedule = strings.TrimSpace(req.Schedule)
	req.Command = strings.TrimSpace(req.Command)

	if req.Name == "" || req.Command == "" || req.Schedule == "" {
		writeError(w, http.StatusBadRequest, "name, schedule and command are required")
		return
	}
	if _, err := scheduleParser.Parse(req.Schedule); err != nil {
		writeError(w, http.StatusBadRequest, "invalid schedule: "+err.Error())
		return
	}

	id, err := newID()
	if err != nil {
		h.log.ErrorContext(r.Context(), "generate job id", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	job := Job{
		ID:        id,
		Name:      req.Name,
		Schedule:  req.Schedule,
		Command:   req.Command,
		CreatedAt: time.Now().UTC(),
	}
	if err := h.store.CreateJob(r.Context(), job); err != nil {
		h.log.ErrorContext(r.Context(), "store job", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	if err := h.sched.Add(job); err != nil {
		h.log.ErrorContext(r.Context(), "schedule job", "job_id", job.ID, "err", err)
	}

	w.Header().Set("Location", "/jobs/"+job.ID)
	writeJSON(w, http.StatusCreated, job)
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	jobs, err := h.store.ListJobs(r.Context())
	if err != nil {
		h.log.ErrorContext(r.Context(), "list jobs", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if jobs == nil {
		jobs = []Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func newID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
