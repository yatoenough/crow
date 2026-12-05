package cron

import (
	"context"
	"errors"
)

var ErrNotFound = errors.New("not found")

type Store interface {
	CreateJob(ctx context.Context, job Job) error
	GetJob(ctx context.Context, id string) (Job, error)
	ListJobs(ctx context.Context) ([]Job, error)
}
