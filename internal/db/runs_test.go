package db

import (
	"context"
	"testing"
	"time"

	"github.com/yatoenough/crow/internal/cron"
)

func TestRunLifecycle(t *testing.T) {
	ctx := context.Background()
	d := openTest(t)
	base := time.Now().UTC().Truncate(time.Millisecond)

	if err := d.CreateJob(ctx, cron.Job{ID: "j", Name: "j", Schedule: "@daily", Command: "true", CreatedAt: base}); err != nil {
		t.Fatal(err)
	}

	// 5 finished runs, oldest first, plus one still running.
	for i := range 5 {
		id := string(rune('a' + i))
		run := cron.Run{ID: id, JobID: "j", Status: cron.RunRunning, StartedAt: base.Add(time.Duration(i) * time.Second), LogFile: "j/" + id + ".log"}
		if err := d.CreateRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		code := 0
		if err := d.FinishRun(ctx, id, cron.RunSucceeded, &code, "", run.StartedAt.Add(time.Millisecond)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.CreateRun(ctx, cron.Run{ID: "live", JobID: "j", Status: cron.RunRunning, StartedAt: base.Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}

	runs, err := d.ListRuns(ctx, "j", 3)
	if err != nil || len(runs) != 3 || runs[0].ID != "e" || runs[2].ID != "c" {
		t.Fatalf("ListRuns = %+v, %v", runs, err)
	}
	if runs[0].ExitCode == nil || *runs[0].ExitCode != 0 || runs[0].FinishedAt == nil || runs[0].LogFile != "j/e.log" {
		t.Fatalf("unexpected run fields: %+v", runs[0])
	}

	// Keep newest 2 finished: prunes a, b, c. The running run is never pruned.
	pruned, err := d.PruneRuns(ctx, "j", 2)
	if err != nil || len(pruned) != 3 {
		t.Fatalf("PruneRuns = %+v, %v", pruned, err)
	}
	left, _ := d.ListRuns(ctx, "j", 100)
	if len(left) != 3 {
		t.Fatalf("left = %d runs, want 3", len(left))
	}

	if err := d.AbortRunningRuns(ctx, "interrupted", base); err != nil {
		t.Fatal(err)
	}
	left, _ = d.ListRuns(ctx, "j", 100)
	for _, r := range left {
		if r.Status == cron.RunRunning {
			t.Fatalf("run %s still running", r.ID)
		}
	}
	if err := d.FinishRun(ctx, "nope", cron.RunFailed, nil, "", base); err == nil {
		t.Fatal("FinishRun on missing run should fail")
	}
}
