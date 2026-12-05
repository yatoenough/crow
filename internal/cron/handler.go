package cron

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	maxBodyBytes = 1 << 20

	defaultLogRuns = 10
	maxLogRuns     = 100
	maxOutputBytes = 64 << 10
)

// JobScheduler is what the handler needs to keep running jobs in sync with the store.
type JobScheduler interface {
	// Add schedules a job, replacing its previous schedule.
	Add(job Job) error
	Remove(jobID string)
	// Trigger queues a run now, returning ErrAlreadyActive, ErrQueueFull or ErrStopping when it can't.
	Trigger(job Job) error
}

type Handler struct {
	store Store
	sched JobScheduler
	logs  *LogFiles
	log   *slog.Logger
}

func NewHandler(store Store, sched JobScheduler, logs *LogFiles, log *slog.Logger) *Handler {
	return &Handler{store: store, sched: sched, logs: logs, log: log}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /jobs", h.create)
	mux.HandleFunc("GET /jobs", h.list)
	mux.HandleFunc("GET /jobs/{id}", h.get)
	mux.HandleFunc("POST /jobs/{id}/pause", h.pause)
	mux.HandleFunc("POST /jobs/{id}/resume", h.resume)
	mux.HandleFunc("PATCH /jobs/{id}", h.patch)
	mux.HandleFunc("DELETE /jobs/{id}", h.delete)
	mux.HandleFunc("POST /jobs/{id}/run", h.run)
	mux.HandleFunc("GET /jobs/{id}/logs", h.logsOf)
}

type createRequest struct {
	Name     string `json:"name"`
	Schedule string `json:"schedule"`
	Command  string `json:"command"`
}

const (
	statusScheduled = "scheduled"
	statusPaused    = "paused"
)

// jobResponse is what the API returns for a paused job.
type jobResponse struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Schedule  string    `json:"schedule"`
	Command   string    `json:"command"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`

	LastRunStatus *RunStatus `json:"last_run_status"`
	LastRunAt     *time.Time `json:"last_run_at"`
}

// scheduledJobResponse adds next_run_at, which only exists while a job is scheduled.
type scheduledJobResponse struct {
	jobResponse
	NextRunAt *time.Time `json:"next_run_at"`
}

// toResponse picks the DTO for the job's state, so a paused job has no next_run_at key at all.
func toResponse(job Job) any {
	base := jobResponse{
		ID:            job.ID,
		Name:          job.Name,
		Schedule:      job.Schedule,
		Command:       job.Command,
		Status:        statusScheduled,
		CreatedAt:     job.CreatedAt,
		LastRunStatus: job.LastRunStatus,
		LastRunAt:     job.LastRunAt,
	}
	if job.Paused {
		base.Status = statusPaused
		return base
	}
	return scheduledJobResponse{jobResponse: base, NextRunAt: nextRun(job.Schedule)}
}

// nextRun is the next time the schedule fires, in UTC; nil if it never does.
func nextRun(schedule string) *time.Time {
	sched, err := scheduleParser.Parse(schedule)
	if err != nil {
		return nil
	}
	next := sched.Next(time.Now())
	if next.IsZero() {
		return nil
	}
	next = next.UTC()
	return &next
}

// decodeBody reads a size-limited JSON body that may only contain known fields.
// It writes the 400 response itself and reports false on failure.
func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return false
	}
	return true
}

func (h *Handler) create(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if !decodeBody(w, r, &req) {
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
	writeJSON(w, http.StatusCreated, toResponse(job))
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	jobs, err := h.store.ListJobs(r.Context())
	if err != nil {
		h.log.ErrorContext(r.Context(), "list jobs", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	out := make([]any, 0, len(jobs))
	for _, job := range jobs {
		out = append(out, toResponse(job))
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": out})
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	job, err := h.store.GetJob(r.Context(), id)
	if err != nil {
		h.writeStoreError(w, r, "get job", id, err)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(job))
}

func (h *Handler) pause(w http.ResponseWriter, r *http.Request)  { h.setPaused(w, r, true) }
func (h *Handler) resume(w http.ResponseWriter, r *http.Request) { h.setPaused(w, r, false) }

// setPaused is idempotent: pausing a paused job (or resuming a scheduled one) just returns it.
func (h *Handler) setPaused(w http.ResponseWriter, r *http.Request, paused bool) {
	id := r.PathValue("id")
	if err := h.store.SetPaused(r.Context(), id, paused); err != nil {
		h.writeStoreError(w, r, "set paused", id, err)
		return
	}
	job, err := h.store.GetJob(r.Context(), id)
	if err != nil {
		h.writeStoreError(w, r, "get job", id, err)
		return
	}
	if err := h.sched.Add(job); err != nil {
		h.log.ErrorContext(r.Context(), "reschedule job", "job_id", id, "err", err)
	}
	writeJSON(w, http.StatusOK, toResponse(job))
}

// patchRequest holds only the fields the caller wants to change.
type patchRequest struct {
	Name     *string `json:"name"`
	Schedule *string `json:"schedule"`
	Command  *string `json:"command"`
}

func (h *Handler) patch(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	var req patchRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if req.Name == nil && req.Schedule == nil && req.Command == nil {
		writeError(w, http.StatusBadRequest, "provide at least one of name, schedule, command")
		return
	}

	job, err := h.store.GetJob(r.Context(), id)
	if err != nil {
		h.writeStoreError(w, r, "get job", id, err)
		return
	}

	fields := []struct {
		name string
		in   *string
		out  *string
	}{
		{"name", req.Name, &job.Name},
		{"schedule", req.Schedule, &job.Schedule},
		{"command", req.Command, &job.Command},
	}
	for _, f := range fields {
		if f.in == nil {
			continue
		}
		v := strings.TrimSpace(*f.in)
		if v == "" {
			writeError(w, http.StatusBadRequest, f.name+" must not be empty")
			return
		}
		*f.out = v
	}
	if req.Schedule != nil {
		if _, err := scheduleParser.Parse(job.Schedule); err != nil {
			writeError(w, http.StatusBadRequest, "invalid schedule: "+err.Error())
			return
		}
	}

	if err := h.store.UpdateJob(r.Context(), job); err != nil {
		h.writeStoreError(w, r, "update job", id, err)
		return
	}
	if err := h.sched.Add(job); err != nil {
		h.log.ErrorContext(r.Context(), "reschedule job", "job_id", id, "err", err)
	}
	writeJSON(w, http.StatusOK, toResponse(job))
}

func (h *Handler) delete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	if err := h.store.DeleteJob(r.Context(), id); err != nil {
		h.writeStoreError(w, r, "delete job", id, err)
		return
	}
	h.sched.Remove(id)
	if err := h.logs.RemoveJob(id); err != nil {
		h.log.WarnContext(r.Context(), "remove job logs", "job_id", id, "err", err)
	}
	w.WriteHeader(http.StatusNoContent)
}

// run queues an immediate run. It returns once the run is queued, not when it finishes;
// the result shows up in the job's logs.
func (h *Handler) run(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	job, err := h.store.GetJob(r.Context(), id)
	if err != nil {
		h.writeStoreError(w, r, "get job", id, err)
		return
	}

	switch err := h.sched.Trigger(job); {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "queued"})
	case errors.Is(err, ErrAlreadyActive):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, ErrQueueFull), errors.Is(err, ErrStopping):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		h.writeStoreError(w, r, "trigger job", id, err)
	}
}

// writeStoreError maps ErrNotFound to 404 and anything else to a logged 500.
func (h *Handler) writeStoreError(w http.ResponseWriter, r *http.Request, op, jobID string, err error) {
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	h.log.ErrorContext(r.Context(), op, "job_id", jobID, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

type runResponse struct {
	Run
	Output          string `json:"output"`
	OutputTruncated bool   `json:"output_truncated"`
}

func (h *Handler) logsOf(w http.ResponseWriter, r *http.Request) {
	limit := defaultLogRuns
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxLogRuns {
			writeError(w, http.StatusBadRequest, "limit must be an integer between 1 and "+strconv.Itoa(maxLogRuns))
			return
		}
		limit = n
	}

	id := r.PathValue("id")
	if _, err := h.store.GetJob(r.Context(), id); err != nil {
		h.writeStoreError(w, r, "get job", id, err)
		return
	}

	runs, err := h.store.ListRuns(r.Context(), id, limit)
	if err != nil {
		h.log.ErrorContext(r.Context(), "list runs", "job_id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	out := make([]runResponse, 0, len(runs))
	for _, run := range runs {
		resp := runResponse{Run: run}
		if run.LogFile != "" {
			output, truncated, err := h.logs.Read(run.LogFile, maxOutputBytes)
			if err != nil {
				h.log.WarnContext(r.Context(), "read run log", "run_id", run.ID, "err", err)
			}
			resp.Output, resp.OutputTruncated = output, truncated
		}
		out = append(out, resp)
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": out})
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
