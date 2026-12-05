package cron

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"time"

	robfigcron "github.com/robfig/cron/v3"
)

const killWaitDelay = 5 * time.Second

var (
	errJobDeleted = errors.New("job deleted")

	ErrAlreadyActive = errors.New("job is already queued or running")
	ErrQueueFull     = errors.New("queue is full")
	ErrStopping      = errors.New("scheduler is stopping")
)

type SchedulerConfig struct {
	Workers     int
	QueueSize   int
	JobTimeout  time.Duration
	MaxLogBytes int64
	Retention   int
}

// Scheduler fires jobs on their cron schedule into a bounded queue that a pool
// of workers drains. A job never runs concurrently with itself.
type Scheduler struct {
	store Store
	logs  *LogFiles
	log   *slog.Logger
	cfg   SchedulerConfig

	cron  *robfigcron.Cron
	queue chan Job

	baseCtx context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	mu       sync.Mutex
	inflight map[string]struct{}
	jobs     map[string]robfigcron.EntryID // every known job; entry 0 means paused (no cron entry)
	running  map[string]context.CancelFunc // cancels the active run of a job
	stopping bool
}

func NewScheduler(store Store, logs *LogFiles, log *slog.Logger, cfg SchedulerConfig) *Scheduler {
	ctx, cancel := context.WithCancel(context.Background())
	return &Scheduler{
		store:    store,
		logs:     logs,
		log:      log,
		cfg:      cfg,
		cron:     robfigcron.New(robfigcron.WithParser(scheduleParser)),
		queue:    make(chan Job, cfg.QueueSize),
		baseCtx:  ctx,
		cancel:   cancel,
		inflight: make(map[string]struct{}),
		jobs:     make(map[string]robfigcron.EntryID),
		running:  make(map[string]context.CancelFunc),
	}
}

// Start recovers from a previous crash, schedules every stored job and starts the workers.
// ctx only bounds startup; running jobs are stopped through Stop.
func (s *Scheduler) Start(ctx context.Context) error {
	if err := s.store.AbortRunningRuns(ctx, "interrupted by restart", time.Now().UTC()); err != nil {
		return fmt.Errorf("abort stale runs: %w", err)
	}

	jobs, err := s.store.ListJobs(ctx)
	if err != nil {
		return fmt.Errorf("list jobs: %w", err)
	}
	for _, job := range jobs {
		if err := s.Add(job); err != nil {
			s.log.Error("skip job with invalid schedule", "job_id", job.ID, "schedule", job.Schedule, "err", err)
		}
	}

	for range s.cfg.Workers {
		s.wg.Add(1)
		go s.worker()
	}
	s.cron.Start()
	s.log.Info("scheduler started", "jobs", len(jobs), "workers", s.cfg.Workers)
	return nil
}

// Add registers a job, replacing its previous registration. A scheduled job gets a
// cron entry; a paused one is only remembered, so it can still be triggered by hand.
// If the new schedule is invalid the old registration stays in place.
// It is safe to call while the scheduler is running.
func (s *Scheduler) Add(job Job) error {
	var id robfigcron.EntryID // 0 for a paused job
	if !job.Paused {
		var err error
		id, err = s.cron.AddFunc(job.Schedule, func() { s.enqueue(job) })
		if err != nil {
			return err
		}
	}

	s.mu.Lock()
	old, known := s.jobs[job.ID]
	s.jobs[job.ID] = id
	s.mu.Unlock()

	if known && old != 0 {
		s.cron.Remove(old)
	}
	return nil
}

// Remove forgets a job and cancels its run if one is active. Runs of the job
// that are already queued are skipped.
func (s *Scheduler) Remove(jobID string) {
	s.mu.Lock()
	id := s.jobs[jobID]
	delete(s.jobs, jobID)
	cancel := s.running[jobID]
	s.mu.Unlock()

	if id != 0 {
		s.cron.Remove(id)
	}
	if cancel != nil {
		cancel()
	}
}

// isKnown reports whether the job is registered, paused or not.
func (s *Scheduler) isKnown(jobID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.jobs[jobID]
	return ok
}

// Stop stops scheduling, drops jobs still waiting in the queue and waits for running
// jobs until ctx expires, after which they are killed.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return nil
	}
	s.stopping = true
	s.mu.Unlock()

	<-s.cron.Stop().Done()

	s.mu.Lock()
	close(s.queue)
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.cancel()
		return nil
	case <-ctx.Done():
		s.log.Warn("shutdown deadline reached, killing running jobs")
		s.cancel()
		<-done
		return ctx.Err()
	}
}

// Trigger queues one run of a registered job right now, even if it is paused,, outside its cron schedule.
// It fails with ErrAlreadyActive, ErrQueueFull, ErrStopping or ErrNotFound.
func (s *Scheduler) Trigger(job Job) error {
	return s.tryEnqueue(job)
}

// enqueue is the cron tick: errors are logged, there is nobody to report them to.
func (s *Scheduler) enqueue(job Job) {
	switch err := s.tryEnqueue(job); {
	case err == nil, errors.Is(err, ErrStopping), errors.Is(err, ErrNotFound):
	case errors.Is(err, ErrAlreadyActive):
		s.log.Warn("job still queued or running, skipping tick", "job_id", job.ID)
	default:
		s.log.Warn("dropping run", "job_id", job.ID, "err", err)
	}
}

func (s *Scheduler) tryEnqueue(job Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopping {
		return ErrStopping
	}
	if _, known := s.jobs[job.ID]; !known {
		return ErrNotFound
	}
	if _, busy := s.inflight[job.ID]; busy {
		return ErrAlreadyActive
	}
	select {
	case s.queue <- job:
		s.inflight[job.ID] = struct{}{}
		return nil
	default:
		return ErrQueueFull
	}
}

func (s *Scheduler) worker() {
	defer s.wg.Done()
	for job := range s.queue {
		if !s.isStopping() {
			s.execute(job)
		}
		s.mu.Lock()
		delete(s.inflight, job.ID)
		s.mu.Unlock()
	}
}

func (s *Scheduler) isStopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopping
}

func (s *Scheduler) execute(job Job) {
	if !s.isKnown(job.ID) {
		return // deleted while it waited in the queue
	}

	// Bookkeeping must survive shutdown cancelling baseCtx.
	dbCtx := context.WithoutCancel(s.baseCtx)

	runID, err := newID()
	if err != nil {
		s.log.Error("generate run id", "job_id", job.ID, "err", err)
		return
	}
	rel := s.logs.RelPath(job.ID, runID)
	run := Run{ID: runID, JobID: job.ID, Status: RunRunning, StartedAt: time.Now().UTC(), LogFile: rel}
	if err := s.store.CreateRun(dbCtx, run); err != nil {
		if !s.isKnown(job.ID) {
			s.log.Debug("job deleted before its run started", "job_id", job.ID)
			return
		}
		s.log.Error("create run", "job_id", job.ID, "err", err)
		return
	}

	status, exitCode, errMsg := s.runCommand(job, runID, rel)

	if err := s.store.FinishRun(dbCtx, runID, status, exitCode, errMsg, time.Now().UTC()); err != nil {
		if errors.Is(err, ErrNotFound) {
			s.log.Debug("run vanished, job was deleted", "job_id", job.ID, "run_id", runID)
			// The delete handler may have cleaned up before our log file existed.
			if err := s.logs.RemoveJob(job.ID); err != nil {
				s.log.Warn("remove log files of deleted job", "job_id", job.ID, "err", err)
			}
			return
		}
		s.log.Error("finish run", "job_id", job.ID, "run_id", runID, "err", err)
	}
	s.log.Info("job finished", "job_id", job.ID, "run_id", runID, "status", status, "error", errMsg)

	s.prune(dbCtx, job.ID)
}

func (s *Scheduler) runCommand(job Job, runID, rel string) (RunStatus, *int, string) {
	ctx, cancelTimeout := context.WithTimeout(s.baseCtx, s.cfg.JobTimeout)
	defer cancelTimeout()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	// Register the cancel handle before touching the disk, and only if the job still
	// exists: otherwise a delete racing with this run would never reach it.
	s.mu.Lock()
	if _, known := s.jobs[job.ID]; !known {
		s.mu.Unlock()
		return RunFailed, nil, errJobDeleted.Error()
	}
	s.running[job.ID] = func() { cancel(errJobDeleted) }
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.running, job.ID)
		s.mu.Unlock()
	}()

	f, err := s.logs.Create(rel)
	if err != nil {
		return RunFailed, nil, "create log file: " + err.Error()
	}
	defer func() { _ = f.Close() }()

	out := newLimitedWriter(f, s.cfg.MaxLogBytes)
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", job.Command) //nolint:gosec // running user-defined commands is the product
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.Env = append(os.Environ(), "CROW_JOB_ID="+job.ID, "CROW_RUN_ID="+runID)
	cmd.WaitDelay = killWaitDelay
	setProcessGroup(cmd)

	runErr := cmd.Run()
	return s.outcome(ctx, runErr)
}

func (s *Scheduler) outcome(ctx context.Context, runErr error) (RunStatus, *int, string) {
	if runErr == nil {
		zero := 0
		return RunSucceeded, &zero, ""
	}
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return RunFailed, nil, fmt.Sprintf("timed out after %s", s.cfg.JobTimeout)
	case errors.Is(context.Cause(ctx), errJobDeleted):
		return RunFailed, nil, "job deleted"
	case errors.Is(ctx.Err(), context.Canceled):
		return RunFailed, nil, "cancelled by shutdown"
	}
	var exitErr *exec.ExitError
	if errors.As(runErr, &exitErr) {
		if code := exitErr.ExitCode(); code >= 0 {
			return RunFailed, &code, runErr.Error()
		}
	}
	return RunFailed, nil, runErr.Error()
}

func (s *Scheduler) prune(ctx context.Context, jobID string) {
	old, err := s.store.PruneRuns(ctx, jobID, s.cfg.Retention)
	if err != nil {
		s.log.Error("prune runs", "job_id", jobID, "err", err)
		return
	}
	for _, r := range old {
		if err := s.logs.Remove(r.LogFile); err != nil {
			s.log.Warn("remove old log file", "path", r.LogFile, "err", err)
		}
	}
}
