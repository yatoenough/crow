package cron

import (
	"context"
	"errors"
	"time"
)

var ErrNotFound = errors.New("not found")

type Store interface {
	CreateJob(ctx context.Context, job Job) error
	GetJob(ctx context.Context, id string) (Job, error)
	ListJobs(ctx context.Context) ([]Job, error)
	// UpdateJob rewrites name, schedule and command of an existing job.
	UpdateJob(ctx context.Context, job Job) error
	// SetPaused pauses or resumes a job.
	SetPaused(ctx context.Context, id string, paused bool) error
	// DeleteJob removes a job and, by cascade, its runs.
	DeleteJob(ctx context.Context, id string) error

	CreateRun(ctx context.Context, run Run) error
	FinishRun(ctx context.Context, id string, status RunStatus, exitCode *int, errMsg string, finishedAt time.Time) error
	// ListRuns returns the most recent runs of a job, newest first.
	ListRuns(ctx context.Context, jobID string, limit int) ([]Run, error)
	// PruneRuns deletes finished runs beyond the newest keep and returns them.
	PruneRuns(ctx context.Context, jobID string, keep int) ([]Run, error)
	// AbortRunningRuns marks runs still flagged running (left by a crash) as failed.
	AbortRunningRuns(ctx context.Context, reason string, at time.Time) error
}
