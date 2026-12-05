package cron

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeStore struct {
	mu   sync.Mutex
	jobs []Job
	runs []Run
}

func (f *fakeStore) CreateRun(_ context.Context, r Run) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs = append(f.runs, r)
	return nil
}

func (f *fakeStore) FinishRun(_ context.Context, id string, st RunStatus, code *int, msg string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.runs {
		if f.runs[i].ID == id {
			f.runs[i].Status, f.runs[i].ExitCode, f.runs[i].Error, f.runs[i].FinishedAt = st, code, msg, &at
			return nil
		}
	}
	return ErrNotFound
}

// ListRuns returns runs newest first.
func (f *fakeStore) ListRuns(_ context.Context, jobID string, limit int) ([]Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []Run{}
	for _, r := range f.runs {
		if r.JobID == jobID {
			out = append(out, r)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].StartedAt.After(out[j].StartedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeStore) PruneRuns(_ context.Context, jobID string, keep int) ([]Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var mine, rest, pruned []Run
	for _, r := range f.runs {
		if r.JobID == jobID && r.Status != RunRunning {
			mine = append(mine, r)
		} else {
			rest = append(rest, r)
		}
	}
	sort.SliceStable(mine, func(i, j int) bool { return mine[i].StartedAt.After(mine[j].StartedAt) })
	if len(mine) > keep {
		pruned = mine[keep:]
		mine = mine[:keep]
	}
	f.runs = append(rest, mine...)
	return pruned, nil
}

func (f *fakeStore) AbortRunningRuns(_ context.Context, reason string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.runs {
		if f.runs[i].Status == RunRunning {
			f.runs[i].Status, f.runs[i].Error, f.runs[i].FinishedAt = RunFailed, reason, &at
		}
	}
	return nil
}

type fakeScheduler struct {
	mu         sync.Mutex
	added      []Job
	removed    []string
	triggered  []Job
	triggerErr error
}

func (f *fakeScheduler) Trigger(j Job) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.triggerErr != nil {
		return f.triggerErr
	}
	f.triggered = append(f.triggered, j)
	return nil
}

func (f *fakeScheduler) Remove(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, id)
}

func (f *fakeScheduler) Add(j Job) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.added = append(f.added, j)
	return nil
}

func (f *fakeStore) CreateJob(_ context.Context, j Job) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs = append(f.jobs, j)
	return nil
}

func (f *fakeStore) GetJob(_ context.Context, id string) (Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, j := range f.jobs {
		if j.ID == id {
			return f.withLastRun(j), nil
		}
	}
	return Job{}, ErrNotFound
}

// withLastRun fills the last-run fields from the newest run. Callers hold f.mu.
func (f *fakeStore) withLastRun(j Job) Job {
	var newest *Run
	for i := range f.runs {
		r := &f.runs[i]
		if r.JobID == j.ID && (newest == nil || r.StartedAt.After(newest.StartedAt)) {
			newest = r
		}
	}
	if newest != nil {
		st, at := newest.Status, newest.StartedAt
		j.LastRunStatus, j.LastRunAt = &st, &at
	}
	return j
}

func (f *fakeStore) SetPaused(_ context.Context, id string, paused bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.jobs {
		if f.jobs[i].ID == id {
			f.jobs[i].Paused = paused
			return nil
		}
	}
	return ErrNotFound
}

func (f *fakeStore) UpdateJob(_ context.Context, job Job) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.jobs {
		if f.jobs[i].ID == job.ID {
			f.jobs[i].Name, f.jobs[i].Schedule, f.jobs[i].Command = job.Name, job.Schedule, job.Command
			return nil
		}
	}
	return ErrNotFound
}

func (f *fakeStore) DeleteJob(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.jobs {
		if f.jobs[i].ID == id {
			f.jobs = append(f.jobs[:i], f.jobs[i+1:]...)
			return nil
		}
	}
	return ErrNotFound
}

func (f *fakeStore) ListJobs(context.Context) ([]Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Job, 0, len(f.jobs))
	for _, j := range f.jobs {
		out = append(out, f.withLastRun(j))
	}
	return out, nil
}

func newTestEnv(t *testing.T) (*http.ServeMux, *fakeStore, *LogFiles) {
	mux, store, logs, _ := newTestEnvSched(t)
	return mux, store, logs
}

func newTestEnvSched(t *testing.T) (*http.ServeMux, *fakeStore, *LogFiles, *fakeScheduler) {
	t.Helper()
	logs, err := NewLogFiles(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logs.Close() })
	store := &fakeStore{}
	sched := &fakeScheduler{}
	h := NewHandler(store, sched, logs, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux, store, logs, sched
}

func TestCreateJob(t *testing.T) {
	tests := []struct {
		name string
		body string
		want int
	}{
		{"valid", `{"name":"a","schedule":"*/5 * * * *","command":"echo hi"}`, http.StatusCreated},
		{"descriptor", `{"name":"a","schedule":"@hourly","command":"echo hi"}`, http.StatusCreated},
		{"bad schedule", `{"name":"a","schedule":"nope","command":"echo hi"}`, http.StatusBadRequest},
		{"missing name", `{"schedule":"@hourly","command":"echo hi"}`, http.StatusBadRequest},
		{"missing command", `{"name":"a","schedule":"@hourly"}`, http.StatusBadRequest},
		{"bad json", `{`, http.StatusBadRequest},
		{"unknown field", `{"name":"a","schedule":"@hourly","command":"x","extra":1}`, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			mux, _, _ := newTestEnv(t)
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(tt.body)))
			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.want, rec.Body)
			}
			if tt.want == http.StatusCreated && rec.Header().Get("Location") == "" {
				t.Error("missing Location header")
			}
		})
	}
}

func TestListJobs(t *testing.T) {
	mux, _, _ := newTestEnv(t)

	empty := httptest.NewRecorder()
	mux.ServeHTTP(empty, httptest.NewRequest(http.MethodGet, "/jobs", nil))
	if !strings.Contains(empty.Body.String(), `"jobs":[]`) {
		t.Fatalf("empty list should be [], got %s", empty.Body)
	}

	for _, n := range []string{"one", "two"} {
		body := `{"name":"` + n + `","schedule":"@daily","command":"true"}`
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(body)))
		if rec.Code != http.StatusCreated {
			t.Fatalf("create %s: %d", n, rec.Code)
		}
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs", nil))
	var resp struct {
		Jobs []Job `json:"jobs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Jobs) != 2 {
		t.Fatalf("got %d jobs, want 2", len(resp.Jobs))
	}
}

func TestJobLogs(t *testing.T) {
	mux, store, logs := newTestEnv(t)
	ctx := context.Background()
	base := time.Now().UTC()

	_ = store.CreateJob(ctx, Job{ID: "j", Name: "j", Schedule: "@daily", Command: "true", CreatedAt: base})
	for i, out := range []string{"first", "second", "third"} {
		id := "r" + string(rune('1'+i))
		rel := logs.RelPath("j", id)
		f, err := logs.Create(rel)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.WriteString(out)
		_ = f.Close()
		_ = store.CreateRun(ctx, Run{ID: id, JobID: "j", Status: RunSucceeded, StartedAt: base.Add(time.Duration(i) * time.Second), LogFile: rel})
	}

	get := func(url string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, url, nil))
		return rec
	}

	rec := get("/jobs/j/logs?limit=2")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	var resp struct {
		Runs []struct {
			ID     string `json:"id"`
			Output string `json:"output"`
		} `json:"runs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Runs) != 2 || resp.Runs[0].ID != "r3" || resp.Runs[0].Output != "third" || resp.Runs[1].Output != "second" {
		t.Fatalf("unexpected runs: %+v", resp.Runs)
	}

	if rec := get("/jobs/j/logs"); !strings.Contains(rec.Body.String(), `"first"`) {
		t.Fatalf("default limit should include all 3 runs: %s", rec.Body)
	}
	if rec := get("/jobs/missing/logs"); rec.Code != http.StatusNotFound {
		t.Fatalf("missing job: status = %d", rec.Code)
	}
	for _, bad := range []string{"0", "101", "abc", "-1"} {
		if rec := get("/jobs/j/logs?limit=" + bad); rec.Code != http.StatusBadRequest {
			t.Fatalf("limit=%s: status = %d, want 400", bad, rec.Code)
		}
	}
}

func TestJobLogsEmptyAndMissingFile(t *testing.T) {
	mux, store, _ := newTestEnv(t)
	ctx := context.Background()
	_ = store.CreateJob(ctx, Job{ID: "j", Name: "j", Schedule: "@daily", Command: "true", CreatedAt: time.Now()})

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs/j/logs", nil))
	if !strings.Contains(rec.Body.String(), `"runs":[]`) {
		t.Fatalf("no runs should give [], got %s", rec.Body)
	}

	_ = store.CreateRun(ctx, Run{ID: "r", JobID: "j", Status: RunSucceeded, StartedAt: time.Now(), LogFile: "j/gone.log"})
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs/j/logs", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"output":""`) {
		t.Fatalf("missing file should give empty output: %d %s", rec.Code, rec.Body)
	}
}

func do(mux *http.ServeMux, method, url, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(method, url, strings.NewReader(body)))
	return rec
}

func seedJob(t *testing.T, store *fakeStore) Job {
	t.Helper()
	job := Job{ID: "j", Name: "orig", Schedule: "@daily", Command: "echo orig", CreatedAt: time.Now().UTC()}
	if err := store.CreateJob(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	return job
}

func TestPatchJob(t *testing.T) {
	tests := []struct {
		name string
		body string
		want Job // expected stored job on success
	}{
		{"name only", `{"name":"renamed"}`, Job{Name: "renamed", Schedule: "@daily", Command: "echo orig"}},
		{"schedule only", `{"schedule":"*/5 * * * *"}`, Job{Name: "orig", Schedule: "*/5 * * * *", Command: "echo orig"}},
		{"command only", `{"command":"  echo new  "}`, Job{Name: "orig", Schedule: "@daily", Command: "echo new"}},
		{"several", `{"name":"n","command":"c"}`, Job{Name: "n", Schedule: "@daily", Command: "c"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux, store, _, sched := newTestEnvSched(t)
			orig := seedJob(t, store)

			rec := do(mux, http.MethodPatch, "/jobs/j", tt.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d: %s", rec.Code, rec.Body)
			}
			var got Job
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Name != tt.want.Name || got.Schedule != tt.want.Schedule || got.Command != tt.want.Command ||
				got.ID != "j" || !got.CreatedAt.Equal(orig.CreatedAt) {
				t.Fatalf("response = %+v, want %+v", got, tt.want)
			}
			stored, _ := store.GetJob(context.Background(), "j")
			if stored.Name != tt.want.Name || stored.Command != tt.want.Command || stored.Schedule != tt.want.Schedule {
				t.Fatalf("stored = %+v", stored)
			}
			if len(sched.added) != 1 || sched.added[0].Schedule != tt.want.Schedule {
				t.Fatalf("scheduler not updated: %+v", sched.added)
			}
		})
	}
}

func TestPatchJobRejects(t *testing.T) {
	tests := []struct {
		name, url, body string
		want            int
	}{
		{"empty object", "/jobs/j", `{}`, http.StatusBadRequest},
		{"bad json", "/jobs/j", `{`, http.StatusBadRequest},
		{"unknown field", "/jobs/j", `{"id":"x"}`, http.StatusBadRequest},
		{"blank name", "/jobs/j", `{"name":"  "}`, http.StatusBadRequest},
		{"blank command", "/jobs/j", `{"command":""}`, http.StatusBadRequest},
		{"bad schedule", "/jobs/j", `{"schedule":"nope"}`, http.StatusBadRequest},
		{"unknown job", "/jobs/missing", `{"name":"x"}`, http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux, store, _, sched := newTestEnvSched(t)
			orig := seedJob(t, store)

			if rec := do(mux, http.MethodPatch, tt.url, tt.body); rec.Code != tt.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.want, rec.Body)
			}
			if stored, _ := store.GetJob(context.Background(), "j"); stored != orig {
				t.Fatalf("job changed by a rejected patch: %+v", stored)
			}
			if len(sched.added) != 0 {
				t.Fatal("scheduler must not be touched by a rejected patch")
			}
		})
	}
}

func TestDeleteJob(t *testing.T) {
	mux, store, logs, sched := newTestEnvSched(t)
	seedJob(t, store)
	rel := logs.RelPath("j", "r1")
	f, err := logs.Create(rel)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	if rec := do(mux, http.MethodDelete, "/jobs/j", ""); rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body)
	}
	if len(sched.removed) != 1 || sched.removed[0] != "j" {
		t.Fatalf("scheduler removed = %v", sched.removed)
	}
	if _, err := store.GetJob(context.Background(), "j"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("job still stored: %v", err)
	}
	if out, _, err := logs.Read(rel, 10); err != nil || out != "" {
		t.Fatalf("log file should be gone (out=%q, err=%v)", out, err)
	}
	if _, err := logs.root.Stat("j"); err == nil {
		t.Fatal("job log directory should be removed")
	}

	if rec := do(mux, http.MethodDelete, "/jobs/j", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("second delete status = %d", rec.Code)
	}
	if rec := do(mux, http.MethodGet, "/jobs/j/logs", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("logs of deleted job status = %d", rec.Code)
	}
}

func TestRunJobNow(t *testing.T) {
	mux, store, _, sched := newTestEnvSched(t)
	job := seedJob(t, store)

	rec := do(mux, http.MethodPost, "/jobs/j/run", "")
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), "queued") {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	if len(sched.triggered) != 1 || sched.triggered[0] != job {
		t.Fatalf("triggered = %+v", sched.triggered)
	}

	if rec := do(mux, http.MethodPost, "/jobs/missing/run", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown job status = %d", rec.Code)
	}
}

func TestRunJobNowRefusals(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"already active", ErrAlreadyActive, http.StatusConflict},
		{"queue full", ErrQueueFull, http.StatusServiceUnavailable},
		{"stopping", ErrStopping, http.StatusServiceUnavailable},
		{"not scheduled", ErrNotFound, http.StatusNotFound},
		{"unexpected", errors.New("boom"), http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux, store, _, sched := newTestEnvSched(t)
			seedJob(t, store)
			sched.triggerErr = tt.err

			if rec := do(mux, http.MethodPost, "/jobs/j/run", ""); rec.Code != tt.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.want, rec.Body)
			}
		})
	}
}

func seedPaused(t *testing.T, store *fakeStore) {
	t.Helper()
	job := Job{ID: "j", Name: "orig", Schedule: "@daily", Command: "echo orig", CreatedAt: time.Now().UTC(), Paused: true}
	if err := store.CreateJob(context.Background(), job); err != nil {
		t.Fatal(err)
	}
}

func decodeMap(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("decode %q: %v", rec.Body, err)
	}
	return m
}

func TestGetJob(t *testing.T) {
	mux, store, _, _ := newTestEnvSched(t)
	seedJob(t, store)

	rec := do(mux, http.MethodGet, "/jobs/j", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	m := decodeMap(t, rec)
	if m["id"] != "j" || m["status"] != "scheduled" || m["name"] != "orig" {
		t.Fatalf("unexpected body: %v", m)
	}

	if rec := do(mux, http.MethodGet, "/jobs/missing", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown job status = %d", rec.Code)
	}
}

func TestNextRunOnlyWhileScheduled(t *testing.T) {
	mux, store, _, _ := newTestEnvSched(t)
	seedJob(t, store)

	m := decodeMap(t, do(mux, http.MethodGet, "/jobs/j", ""))
	next, ok := m["next_run_at"].(string)
	if !ok {
		t.Fatalf("scheduled job needs next_run_at: %v", m)
	}
	at, err := time.Parse(time.RFC3339Nano, next)
	if err != nil || !at.After(time.Now()) {
		t.Fatalf("next_run_at = %q (%v), want a future time", next, err)
	}

	m = decodeMap(t, do(mux, http.MethodPost, "/jobs/j/pause", ""))
	if _, present := m["next_run_at"]; present {
		t.Fatalf("paused job must not have a next_run_at key: %v", m)
	}
	if m["status"] != "paused" {
		t.Fatalf("status = %v", m["status"])
	}

	// The list uses the same DTOs.
	list := decodeMap(t, do(mux, http.MethodGet, "/jobs", ""))["jobs"].([]any)
	if _, present := list[0].(map[string]any)["next_run_at"]; present || len(list) != 1 {
		t.Fatalf("list should hide next_run_at for a paused job: %v", list)
	}
}

func TestPauseAndResume(t *testing.T) {
	mux, store, _, sched := newTestEnvSched(t)
	seedJob(t, store)

	for i := range 2 { // second call proves idempotence
		rec := do(mux, http.MethodPost, "/jobs/j/pause", "")
		if rec.Code != http.StatusOK || decodeMap(t, rec)["status"] != "paused" {
			t.Fatalf("pause #%d: %d %s", i, rec.Code, rec.Body)
		}
	}
	if last := sched.added[len(sched.added)-1]; !last.Paused {
		t.Fatalf("scheduler should be told the job is paused: %+v", last)
	}
	if stored, _ := store.GetJob(context.Background(), "j"); !stored.Paused {
		t.Fatal("pause not persisted")
	}

	for i := range 2 {
		rec := do(mux, http.MethodPost, "/jobs/j/resume", "")
		m := decodeMap(t, rec)
		if rec.Code != http.StatusOK || m["status"] != "scheduled" || m["next_run_at"] == nil {
			t.Fatalf("resume #%d: %d %s", i, rec.Code, rec.Body)
		}
	}
	if last := sched.added[len(sched.added)-1]; last.Paused {
		t.Fatalf("scheduler should be told the job is scheduled: %+v", last)
	}

	for _, action := range []string{"pause", "resume"} {
		if rec := do(mux, http.MethodPost, "/jobs/missing/"+action, ""); rec.Code != http.StatusNotFound {
			t.Fatalf("%s unknown job status = %d", action, rec.Code)
		}
	}
}

func TestPatchKeepsPausedJobPaused(t *testing.T) {
	mux, store, _, sched := newTestEnvSched(t)
	seedPaused(t, store)

	rec := do(mux, http.MethodPatch, "/jobs/j", `{"name":"renamed"}`)
	m := decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != "paused" || m["name"] != "renamed" {
		t.Fatalf("patch: %d %s", rec.Code, rec.Body)
	}
	if _, present := m["next_run_at"]; present {
		t.Fatal("paused job must not have next_run_at")
	}
	if len(sched.added) != 1 || !sched.added[0].Paused {
		t.Fatalf("scheduler must keep the job paused: %+v", sched.added)
	}
}

func TestJobLastRunFields(t *testing.T) {
	mux, store, _, _ := newTestEnvSched(t)
	seedJob(t, store)

	m := decodeMap(t, do(mux, http.MethodGet, "/jobs/j", ""))
	if v, present := m["last_run_status"]; !present || v != nil {
		t.Fatalf("last_run_status should be null before any run: %v", m)
	}
	if v, present := m["last_run_at"]; !present || v != nil {
		t.Fatalf("last_run_at should be null before any run: %v", m)
	}

	started := time.Now().UTC().Truncate(time.Millisecond)
	_ = store.CreateRun(context.Background(), Run{ID: "r", JobID: "j", Status: RunFailed, StartedAt: started})

	m = decodeMap(t, do(mux, http.MethodGet, "/jobs/j", ""))
	if m["last_run_status"] != "failed" || m["last_run_at"] == nil {
		t.Fatalf("last run missing: %v", m)
	}
}
