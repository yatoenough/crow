package db

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/yatoenough/crow/internal/cron"
)

func (d *DB) CreateJob(ctx context.Context, job cron.Job) error {
	_, err := d.sql.ExecContext(ctx,
		`INSERT INTO jobs (id, name, schedule, command, created_at) VALUES (?, ?, ?, ?, ?)`,
		job.ID, job.Name, job.Schedule, job.Command, job.CreatedAt.UnixMilli())
	return err
}

func (d *DB) GetJob(ctx context.Context, id string) (cron.Job, error) {
	row := d.sql.QueryRowContext(ctx,
		`SELECT id, name, schedule, command, created_at FROM jobs WHERE id = ?`, id)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return cron.Job{}, cron.ErrNotFound
	}
	return job, err
}

func (d *DB) ListJobs(ctx context.Context) ([]cron.Job, error) {
	rows, err := d.sql.QueryContext(ctx,
		`SELECT id, name, schedule, command, created_at FROM jobs ORDER BY created_at, id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	jobs := []cron.Job{}
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (d *DB) UpdateJob(ctx context.Context, job cron.Job) error {
	res, err := d.sql.ExecContext(ctx,
		`UPDATE jobs SET name = ?, schedule = ?, command = ? WHERE id = ?`,
		job.Name, job.Schedule, job.Command, job.ID)
	if err != nil {
		return err
	}
	return requireAffected(res)
}

func (d *DB) DeleteJob(ctx context.Context, id string) error {
	res, err := d.sql.ExecContext(ctx, `DELETE FROM jobs WHERE id = ?`, id)
	if err != nil {
		return err
	}
	return requireAffected(res)
}

func requireAffected(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return cron.ErrNotFound
	}
	return nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanJob(s scanner) (cron.Job, error) {
	var (
		job     cron.Job
		created int64
	)
	if err := s.Scan(&job.ID, &job.Name, &job.Schedule, &job.Command, &created); err != nil {
		return cron.Job{}, err
	}
	job.CreatedAt = time.UnixMilli(created).UTC()
	return job, nil
}
