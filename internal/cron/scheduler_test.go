package cron

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type schedFixture struct {
	store *fakeStore
	logs  *LogFiles
	sched *Scheduler
}

func newSched(t *testing.T, cfg SchedulerConfig) *schedFixture {
	t.Helper()
	logs, err := NewLogFiles(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logs.Close() })

	if cfg.Workers == 0 {
		cfg.Workers = 2
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 10
	}
	if cfg.JobTimeout == 0 {
		cfg.JobTimeout = 10 * time.Second
	}
	if cfg.MaxLogBytes == 0 {
		cfg.MaxLogBytes = 1 << 20
	}
	if cfg.Retention == 0 {
		cfg.Retention = 50
	}

	store := &fakeStore{}
	sched := NewScheduler(store, logs, slog.New(slog.NewTextHandler(io.Discard, nil)), cfg)
	if err := sched.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sched.Stop(ctx)
	})
	return &schedFixture{store: store, logs: logs, sched: sched}
}

func (f *schedFixture) waitFinished(t *testing.T, jobID string, n int) []Run {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		runs, _ := f.store.ListRuns(context.Background(), jobID, 100)
		done := 0
		for _, r := range runs {
			if r.Status != RunRunning {
				done++
			}
		}
		if done >= n {
			return runs
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d finished runs of %s", n, jobID)
	return nil
}

// enqueue schedules the job (on a schedule that never fires in tests) and queues one run.
func (f *schedFixture) enqueue(job Job) {
	if job.Schedule == "" {
		job.Schedule = "@yearly"
	}
	if err := f.sched.Add(job); err != nil {
		panic(err)
	}
	f.sched.enqueue(job)
}

// waitIdle waits until no job is queued or running (including post-run pruning).
func (f *schedFixture) waitIdle(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		f.sched.mu.Lock()
		n := len(f.sched.inflight)
		f.sched.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("scheduler never became idle")
}

func TestSchedulerRunsJobAndCapturesOutput(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	job := Job{ID: "j1", Command: `echo out; echo err >&2; echo "id=$CROW_JOB_ID"`}

	f.enqueue(job)
	runs := f.waitFinished(t, "j1", 1)

	r := runs[0]
	if r.Status != RunSucceeded || r.ExitCode == nil || *r.ExitCode != 0 {
		t.Fatalf("run = %+v", r)
	}
	out, truncated, err := f.logs.Read(r.LogFile, 1<<16)
	if err != nil || truncated {
		t.Fatalf("Read: %v truncated=%v", err, truncated)
	}
	for _, want := range []string{"out", "err", "id=j1"} {
		if !strings.Contains(out, want) {
			t.Errorf("output %q missing %q", out, want)
		}
	}
}

func TestSchedulerRecordsFailure(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	f.enqueue(Job{ID: "j2", Command: "exit 3"})

	r := f.waitFinished(t, "j2", 1)[0]
	if r.Status != RunFailed || r.ExitCode == nil || *r.ExitCode != 3 {
		t.Fatalf("run = %+v", r)
	}
}

func TestSchedulerTimeoutKillsProcessGroup(t *testing.T) {
	f := newSched(t, SchedulerConfig{JobTimeout: 200 * time.Millisecond})

	start := time.Now()
	f.enqueue(Job{ID: "j3", Command: "sleep 30; echo done"})
	r := f.waitFinished(t, "j3", 1)[0]

	if r.Status != RunFailed || !strings.Contains(r.Error, "timed out") {
		t.Fatalf("run = %+v", r)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %s; child process was not killed", time.Since(start))
	}
}

func TestSchedulerSkipsOverlappingRuns(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	job := Job{ID: "j4", Command: "sleep 0.3"}

	f.enqueue(job)
	f.enqueue(job) // still in flight, must be skipped
	f.waitIdle(t)

	if runs, _ := f.store.ListRuns(context.Background(), "j4", 10); len(runs) != 1 {
		t.Fatalf("got %d runs, want 1", len(runs))
	}
}

func TestSchedulerPrunesOldRunsAndFiles(t *testing.T) {
	f := newSched(t, SchedulerConfig{Retention: 2, Workers: 1})
	job := Job{ID: "j5", Command: "true"}

	var first string
	for i := range 4 {
		f.enqueue(job)
		f.waitIdle(t)
		if i == 0 {
			runs, _ := f.store.ListRuns(context.Background(), "j5", 1)
			first = runs[0].LogFile
		}
	}

	runs, _ := f.store.ListRuns(context.Background(), "j5", 100)
	if len(runs) != 2 {
		t.Fatalf("kept %d runs, want 2", len(runs))
	}
	if out, _, err := f.logs.Read(first, 100); err != nil || out != "" {
		t.Fatalf("pruned log file should be gone, got %q, %v", out, err)
	}
}

func TestSchedulerStartAbortsStaleRuns(t *testing.T) {
	logs, _ := NewLogFiles(t.TempDir())
	t.Cleanup(func() { _ = logs.Close() })
	store := &fakeStore{runs: []Run{{ID: "old", JobID: "x", Status: RunRunning}}}

	s := NewScheduler(store, logs, slog.New(slog.NewTextHandler(io.Discard, nil)),
		SchedulerConfig{Workers: 1, QueueSize: 1, JobTimeout: time.Second, MaxLogBytes: 10, Retention: 1})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = s.Stop(context.Background())

	if got := store.runs[0]; got.Status != RunFailed || got.Error == "" {
		t.Fatalf("stale run not aborted: %+v", got)
	}
}

func TestSchedulerStopKillsRunningJobsAfterDeadline(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	f.enqueue(Job{ID: "j6", Command: "sleep 30; echo done"})
	time.Sleep(200 * time.Millisecond) // let the worker pick it up

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := f.sched.Stop(ctx); err == nil {
		t.Fatal("Stop should report the deadline was hit")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("Stop took %s", time.Since(start))
	}
	r := f.waitFinished(t, "j6", 1)[0]
	if r.Status != RunFailed || !strings.Contains(r.Error, "shutdown") {
		t.Fatalf("run = %+v", r)
	}
}

func TestSchedulerAddReplacesAndRemoveClears(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	job := Job{ID: "j7", Schedule: "@yearly", Command: "true"}

	for range 2 {
		if err := f.sched.Add(job); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(f.sched.cron.Entries()); n != 1 {
		t.Fatalf("entries = %d, want 1 after re-adding the same job", n)
	}

	job.Schedule = "not a schedule"
	if err := f.sched.Add(job); err == nil {
		t.Fatal("invalid schedule should be rejected")
	}
	if n := len(f.sched.cron.Entries()); n != 1 || !f.sched.isKnown("j7") {
		t.Fatalf("a rejected Add must keep the old schedule (entries=%d)", n)
	}

	f.sched.Remove("j7")
	if n := len(f.sched.cron.Entries()); n != 0 || f.sched.isKnown("j7") {
		t.Fatalf("entries = %d after Remove", n)
	}
}

func TestSchedulerRemoveCancelsRunningJob(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	f.enqueue(Job{ID: "j8", Command: "sleep 30; echo done"})
	time.Sleep(200 * time.Millisecond) // let it start

	start := time.Now()
	f.sched.Remove("j8")
	r := f.waitFinished(t, "j8", 1)[0]

	if r.Status != RunFailed || r.Error != "job deleted" {
		t.Fatalf("run = %+v", r)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %s to cancel", time.Since(start))
	}
}

func TestSchedulerSkipsQueuedRunOfRemovedJob(t *testing.T) {
	// One worker kept busy so the second job waits in the queue.
	f := newSched(t, SchedulerConfig{Workers: 1})
	f.enqueue(Job{ID: "busy", Command: "sleep 0.5"})
	time.Sleep(100 * time.Millisecond)

	f.enqueue(Job{ID: "doomed", Command: "echo should-not-run"})
	f.sched.Remove("doomed")
	f.waitIdle(t)

	if runs, _ := f.store.ListRuns(context.Background(), "doomed", 10); len(runs) != 0 {
		t.Fatalf("removed job ran anyway: %+v", runs)
	}
}

func TestSchedulerTrigger(t *testing.T) {
	f := newSched(t, SchedulerConfig{Workers: 1, QueueSize: 1})
	add := func(id, cmd string) Job {
		j := Job{ID: id, Schedule: "@yearly", Command: cmd}
		if err := f.sched.Add(j); err != nil {
			t.Fatal(err)
		}
		return j
	}

	// An unscheduled job can't be triggered.
	if err := f.sched.Trigger(Job{ID: "ghost", Command: "true"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unscheduled Trigger = %v, want ErrNotFound", err)
	}

	busy := add("busy", "sleep 0.5")
	if err := f.sched.Trigger(busy); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // the single worker is now running it

	if err := f.sched.Trigger(busy); !errors.Is(err, ErrAlreadyActive) {
		t.Fatalf("second Trigger = %v, want ErrAlreadyActive", err)
	}
	if err := f.sched.Trigger(add("queued", "echo hi")); err != nil {
		t.Fatalf("queueing behind a busy worker: %v", err)
	}
	if err := f.sched.Trigger(add("overflow", "true")); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Trigger on a full queue = %v, want ErrQueueFull", err)
	}

	f.waitFinished(t, "queued", 1)
	f.waitIdle(t)
	if runs, _ := f.store.ListRuns(context.Background(), "overflow", 10); len(runs) != 0 {
		t.Fatal("a refused Trigger must not run")
	}
	if err := f.sched.Trigger(busy); err != nil {
		t.Fatalf("Trigger after the job finished: %v", err)
	}
}

func TestSchedulerTriggerWhileStopping(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	job := Job{ID: "j9", Schedule: "@yearly", Command: "true"}
	_ = f.sched.Add(job)
	_ = f.sched.Stop(context.Background())

	if err := f.sched.Trigger(job); !errors.Is(err, ErrStopping) {
		t.Fatalf("Trigger = %v, want ErrStopping", err)
	}
}

func TestSchedulerPausedJobs(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	job := Job{ID: "j10", Schedule: "@yearly", Command: "echo manual"}

	if err := f.sched.Add(job); err != nil {
		t.Fatal(err)
	}
	if n := len(f.sched.cron.Entries()); n != 1 {
		t.Fatalf("scheduled job: entries = %d, want 1", n)
	}

	job.Paused = true
	if err := f.sched.Add(job); err != nil {
		t.Fatal(err)
	}
	if n := len(f.sched.cron.Entries()); n != 0 || !f.sched.isKnown("j10") {
		t.Fatalf("paused job: entries = %d, known = %v; want 0 and true", n, f.sched.isKnown("j10"))
	}

	// Paused jobs can still be run by hand.
	if err := f.sched.Trigger(job); err != nil {
		t.Fatalf("Trigger on a paused job: %v", err)
	}
	f.waitFinished(t, "j10", 1)

	job.Paused = false
	if err := f.sched.Add(job); err != nil {
		t.Fatal(err)
	}
	if n := len(f.sched.cron.Entries()); n != 1 {
		t.Fatalf("resumed job: entries = %d, want 1", n)
	}

	// Removing a paused job must not touch cron entries that don't exist.
	job.Paused = true
	_ = f.sched.Add(job)
	f.sched.Remove("j10")
	if f.sched.isKnown("j10") || len(f.sched.cron.Entries()) != 0 {
		t.Fatal("Remove should clear a paused job")
	}
}

func TestSchedulerPauseLetsRunFinish(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	job := Job{ID: "j11", Schedule: "@yearly", Command: "sleep 0.4; echo finished"}
	f.enqueue(job)
	time.Sleep(150 * time.Millisecond) // running now

	job.Paused = true
	if err := f.sched.Add(job); err != nil {
		t.Fatal(err)
	}

	r := f.waitFinished(t, "j11", 1)[0]
	if r.Status != RunSucceeded {
		t.Fatalf("pausing must not kill a run in progress: %+v", r)
	}
}

// A delete can land after execute's membership check but before the command starts.
// Such a run must not start the command or leave a log file behind.
func TestRunCommandForDeletedJobDoesNothing(t *testing.T) {
	f := newSched(t, SchedulerConfig{})
	job := Job{ID: "gone", Command: "echo should-not-run"} // never registered
	rel := f.logs.RelPath(job.ID, "r1")

	status, code, msg := f.sched.runCommand(job, "r1", rel)
	if status != RunFailed || code != nil || msg != "job deleted" {
		t.Fatalf("got %v %v %q", status, code, msg)
	}
	if _, err := f.logs.root.Stat(rel); err == nil {
		t.Fatal("no log file may be created for a deleted job")
	}
}
