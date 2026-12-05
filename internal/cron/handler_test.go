package cron

import (
	"context"
	"encoding/json"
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
	mu    sync.Mutex
	added []Job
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
			return j, nil
		}
	}
	return Job{}, ErrNotFound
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
	return append([]Job(nil), f.jobs...), nil
}

func newTestEnv(t *testing.T) (*http.ServeMux, *fakeStore, *LogFiles) {
	t.Helper()
	logs, err := NewLogFiles(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logs.Close() })
	store := &fakeStore{}
	h := NewHandler(store, &fakeScheduler{}, logs, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux, store, logs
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
