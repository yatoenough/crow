package cron

import "time"

type Job struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Schedule  string    `json:"schedule"`
	Command   string    `json:"command"`
	CreatedAt time.Time `json:"created_at"`

	Paused bool `json:"-"`
	// LastRunStatus and LastRunAt describe the newest run; nil until the job has run.
	LastRunStatus *RunStatus `json:"-"`
	LastRunAt     *time.Time `json:"-"`
}

type RunStatus string

const (
	RunRunning   RunStatus = "running"
	RunSucceeded RunStatus = "succeeded"
	RunFailed    RunStatus = "failed"
)

// Run is a single execution of a Job.
type Run struct {
	ID         string     `json:"id"`
	JobID      string     `json:"job_id"`
	Status     RunStatus  `json:"status"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
	ExitCode   *int       `json:"exit_code"`
	Error      string     `json:"error,omitempty"`
	// LogFile is the output file path relative to the log directory.
	LogFile string `json:"-"`
}
