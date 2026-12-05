package db

import (
	"context"
	"database/sql"
	"time"

	"github.com/yatoenough/crow/internal/cron"
)

const runColumns = `id, job_id, status, started_at, finished_at, exit_code, error, log_file`

func (d *DB) CreateRun(ctx context.Context, run cron.Run) error {
	_, err := d.sql.ExecContext(ctx,
		`INSERT INTO job_runs (id, job_id, status, started_at, error, log_file) VALUES (?, ?, ?, ?, ?, ?)`,
		run.ID, run.JobID, string(run.Status), run.StartedAt.UnixMilli(), run.Error, run.LogFile)
	return err
}

func (d *DB) FinishRun(ctx context.Context, id string, status cron.RunStatus, exitCode *int, errMsg string, finishedAt time.Time) error {
	res, err := d.sql.ExecContext(ctx,
		`UPDATE job_runs SET status = ?, exit_code = ?, error = ?, finished_at = ? WHERE id = ?`,
		string(status), exitCode, errMsg, finishedAt.UnixMilli(), id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return cron.ErrNotFound
	}
	return nil
}

func (d *DB) ListRuns(ctx context.Context, jobID string, limit int) ([]cron.Run, error) {
	rows, err := d.sql.QueryContext(ctx,
		`SELECT `+runColumns+` FROM job_runs WHERE job_id = ? ORDER BY started_at DESC, id DESC LIMIT ?`,
		jobID, limit)
	if err != nil {
		return nil, err
	}
	return collectRuns(rows)
}

func (d *DB) PruneRuns(ctx context.Context, jobID string, keep int) ([]cron.Run, error) {
	tx, err := d.sql.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx,
		`SELECT `+runColumns+` FROM job_runs
		 WHERE job_id = ? AND status != ?
		 ORDER BY started_at DESC, id DESC LIMIT -1 OFFSET ?`,
		jobID, string(cron.RunRunning), keep)
	if err != nil {
		return nil, err
	}
	old, err := collectRuns(rows)
	if err != nil {
		return nil, err
	}

	for _, r := range old {
		if _, err := tx.ExecContext(ctx, `DELETE FROM job_runs WHERE id = ?`, r.ID); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return old, nil
}

func (d *DB) AbortRunningRuns(ctx context.Context, reason string, at time.Time) error {
	_, err := d.sql.ExecContext(ctx,
		`UPDATE job_runs SET status = ?, error = ?, finished_at = ? WHERE status = ?`,
		string(cron.RunFailed), reason, at.UnixMilli(), string(cron.RunRunning))
	return err
}

func collectRuns(rows *sql.Rows) ([]cron.Run, error) {
	defer func() { _ = rows.Close() }()

	runs := []cron.Run{}
	for rows.Next() {
		var (
			r        cron.Run
			status   string
			started  int64
			finished sql.NullInt64
			exit     sql.NullInt64
		)
		if err := rows.Scan(&r.ID, &r.JobID, &status, &started, &finished, &exit, &r.Error, &r.LogFile); err != nil {
			return nil, err
		}
		r.Status = cron.RunStatus(status)
		r.StartedAt = time.UnixMilli(started).UTC()
		if finished.Valid {
			t := time.UnixMilli(finished.Int64).UTC()
			r.FinishedAt = &t
		}
		if exit.Valid {
			c := int(exit.Int64)
			r.ExitCode = &c
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}
