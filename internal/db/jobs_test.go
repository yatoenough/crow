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
