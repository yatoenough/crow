package db

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/yatoenough/crow/internal/cron"
)

func openTest(t *testing.T) *DB {
	t.Helper()
	d, err := Open(context.Background(), filepath.Join(t.TempDir(), "sub", "crow.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func TestJobsRoundTrip(t *testing.T) {
	ctx := context.Background()
	d := openTest(t)

	base := time.Now().UTC().Truncate(time.Millisecond)
	a := cron.Job{ID: "a", Name: "A", Schedule: "@daily", Command: "true", CreatedAt: base}
	b := cron.Job{ID: "b", Name: "B", Schedule: "@hourly", Command: "false", CreatedAt: base.Add(time.Second)}
	for _, j := range []cron.Job{b, a} {
		if err := d.CreateJob(ctx, j); err != nil {
			t.Fatal(err)
		}
	}

	got, err := d.GetJob(ctx, "a")
	if err != nil || got != a {
		t.Fatalf("GetJob = %+v, %v; want %+v", got, err, a)
	}
	if _, err := d.GetJob(ctx, "missing"); !errors.Is(err, cron.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}

	list, err := d.ListJobs(ctx)
	if err != nil || len(list) != 2 || list[0].ID != "a" || list[1].ID != "b" {
		t.Fatalf("ListJobs = %+v, %v", list, err)
	}
}

func TestPersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "crow.db")

	d, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.CreateJob(ctx, cron.Job{ID: "x", Name: "x", Schedule: "@daily", Command: "true", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	_ = d.Close()

	d, err = Open(ctx, path) // also exercises idempotent migrations
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	if _, err := d.GetJob(ctx, "x"); err != nil {
		t.Fatal(err)
	}
}

func TestUpdateAndDeleteJob(t *testing.T) {
	ctx := context.Background()
	d := openTest(t)
	created := time.Now().UTC().Truncate(time.Millisecond)
	job := cron.Job{ID: "j", Name: "old", Schedule: "@daily", Command: "true", CreatedAt: created}
	if err := d.CreateJob(ctx, job); err != nil {
		t.Fatal(err)
	}

	job.Name, job.Schedule, job.Command = "new", "@hourly", "false"
	job.CreatedAt = created.Add(time.Hour) // must be ignored by UpdateJob
	if err := d.UpdateJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	got, _ := d.GetJob(ctx, "j")
	if got.Name != "new" || got.Schedule != "@hourly" || got.Command != "false" || !got.CreatedAt.Equal(created) {
		t.Fatalf("after update: %+v", got)
	}
	if err := d.UpdateJob(ctx, cron.Job{ID: "nope"}); !errors.Is(err, cron.ErrNotFound) {
		t.Fatalf("UpdateJob missing = %v", err)
	}

	if err := d.CreateRun(ctx, cron.Run{ID: "r", JobID: "j", Status: cron.RunRunning, StartedAt: created}); err != nil {
		t.Fatal(err)
	}
	if err := d.DeleteJob(ctx, "j"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.GetJob(ctx, "j"); !errors.Is(err, cron.ErrNotFound) {
		t.Fatalf("job still there: %v", err)
	}
	if runs, _ := d.ListRuns(ctx, "j", 10); len(runs) != 0 {
		t.Fatalf("runs should cascade-delete, got %+v", runs)
	}
	if err := d.DeleteJob(ctx, "j"); !errors.Is(err, cron.ErrNotFound) {
		t.Fatalf("second delete = %v", err)
	}
}

func TestPausedAndLastRun(t *testing.T) {
	ctx := context.Background()
	d := openTest(t)
	base := time.Now().UTC().Truncate(time.Millisecond)
	if err := d.CreateJob(ctx, cron.Job{ID: "j", Name: "j", Schedule: "@daily", Command: "true", CreatedAt: base}); err != nil {
		t.Fatal(err)
	}

	got, _ := d.GetJob(ctx, "j")
	if got.Paused || got.LastRunStatus != nil || got.LastRunAt != nil {
		t.Fatalf("fresh job: %+v", got)
	}

	// Two runs; the newer one must win, whatever order they were inserted in.
	newer := cron.Run{ID: "b", JobID: "j", Status: cron.RunRunning, StartedAt: base.Add(time.Minute)}
	older := cron.Run{ID: "a", JobID: "j", Status: cron.RunRunning, StartedAt: base}
	for _, r := range []cron.Run{newer, older} {
		if err := d.CreateRun(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	_ = d.FinishRun(ctx, "a", cron.RunSucceeded, nil, "", base)
	_ = d.FinishRun(ctx, "b", cron.RunFailed, nil, "boom", base)

	got, _ = d.GetJob(ctx, "j")
	if got.LastRunStatus == nil || *got.LastRunStatus != cron.RunFailed || got.LastRunAt == nil || !got.LastRunAt.Equal(newer.StartedAt) {
		t.Fatalf("last run = %v at %v", got.LastRunStatus, got.LastRunAt)
	}
	list, _ := d.ListJobs(ctx)
	if len(list) != 1 || list[0].LastRunStatus == nil || *list[0].LastRunStatus != cron.RunFailed {
		t.Fatalf("ListJobs last run: %+v", list)
	}

	if err := d.SetPaused(ctx, "j", true); err != nil {
		t.Fatal(err)
	}
	if got, _ = d.GetJob(ctx, "j"); !got.Paused {
		t.Fatal("job should be paused")
	}
	if err := d.SetPaused(ctx, "j", false); err != nil {
		t.Fatal(err)
	}
	if got, _ = d.GetJob(ctx, "j"); got.Paused {
		t.Fatal("job should be resumed")
	}
	if err := d.SetPaused(ctx, "nope", true); !errors.Is(err, cron.ErrNotFound) {
		t.Fatalf("SetPaused missing = %v", err)
	}
}

func TestCreatePausedJobAndMigrationKeepsOldJobs(t *testing.T) {
	ctx := context.Background()
	d := openTest(t)
	if err := d.CreateJob(ctx, cron.Job{ID: "p", Name: "p", Schedule: "@daily", Command: "true", CreatedAt: time.Now(), Paused: true}); err != nil {
		t.Fatal(err)
	}
	if got, _ := d.GetJob(ctx, "p"); !got.Paused {
		t.Fatal("job created paused should stay paused")
	}

	// A row written before migration 0002 (no paused column value) defaults to scheduled.
	if _, err := d.sql.ExecContext(ctx,
		`INSERT INTO jobs (id, name, schedule, command, created_at) VALUES ('old', 'old', '@daily', 'true', 1)`); err != nil {
		t.Fatal(err)
	}
	if got, _ := d.GetJob(ctx, "old"); got.Paused {
		t.Fatal("pre-existing jobs must default to scheduled")
	}
}
