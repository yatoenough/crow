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

// JobScheduler is what the handler needs to start running newly registered jobs.
type JobScheduler interface {
	Add(job Job) error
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
	mux.HandleFunc("GET /jobs/{id}/logs", h.logsOf)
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
		if errors.Is(err, ErrNotFound) {
			writeError(w, http.StatusNotFound, "job not found")
			return
		}
		h.log.ErrorContext(r.Context(), "get job", "job_id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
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
