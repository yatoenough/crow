CREATE TABLE jobs (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    schedule   TEXT NOT NULL,
    command    TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE job_runs (
    id          TEXT PRIMARY KEY,
    job_id      TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    status      TEXT NOT NULL,
    started_at  INTEGER NOT NULL,
    finished_at INTEGER,
    exit_code   INTEGER,
    error       TEXT NOT NULL DEFAULT '',
    log_file    TEXT NOT NULL DEFAULT ''
);

CREATE INDEX idx_job_runs_job_started ON job_runs(job_id, started_at DESC);
