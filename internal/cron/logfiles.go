package cron

import (
	"fmt"
	"io"
	"os"
	"path"
	"strings"
)

// LogFiles stores per-run output files under a single directory. All access goes
// through os.Root, so stored paths can never escape the directory.
type LogFiles struct {
	root *os.Root
}

func NewLogFiles(dir string) (*LogFiles, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create log dir: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open log dir: %w", err)
	}
	return &LogFiles{root: root}, nil
}

func (l *LogFiles) Close() error {
	return l.root.Close()
}

// RelPath is the location of a run's log file, relative to the log directory.
func (l *LogFiles) RelPath(jobID, runID string) string {
	return path.Join(jobID, runID+".log")
}

func (l *LogFiles) Create(rel string) (*os.File, error) {
	if err := l.root.MkdirAll(path.Dir(rel), 0o750); err != nil {
		return nil, err
	}
	return l.root.OpenFile(rel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
}

// Read returns up to the last maxBytes of the file, and whether anything was cut off.
// A missing file yields empty output.
func (l *LogFiles) Read(rel string, maxBytes int64) (string, bool, error) {
	f, err := l.root.Open(rel)
	if os.IsNotExist(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return "", false, err
	}
	truncated := info.Size() > maxBytes
	if truncated {
		if _, err := f.Seek(info.Size()-maxBytes, io.SeekStart); err != nil {
			return "", false, err
		}
	}
	b, err := io.ReadAll(io.LimitReader(f, maxBytes))
	if err != nil {
		return "", false, err
	}
	return strings.ToValidUTF8(string(b), "�"), truncated, nil
}

func (l *LogFiles) Remove(rel string) error {
	err := l.root.Remove(rel)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

// RemoveJob deletes every log file of a job.
func (l *LogFiles) RemoveJob(jobID string) error {
	if jobID == "" {
		return nil
	}
	return l.root.RemoveAll(jobID)
}
