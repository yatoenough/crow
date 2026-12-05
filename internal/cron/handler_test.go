package cron

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestMux() *http.ServeMux {
	h := NewHandler(NewMemoryStore(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux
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
			newTestMux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(tt.body)))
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
	mux := newTestMux()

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
