package cron

import "io"

const truncationNotice = "\n[output truncated]\n"

// limitedWriter forwards at most limit bytes, then appends a notice and silently
// discards the rest. It always reports a full write so the child process never
// sees an error because of the cap.
type limitedWriter struct {
	w         io.Writer
	remaining int64
	truncated bool
}

func newLimitedWriter(w io.Writer, limit int64) *limitedWriter {
	return &limitedWriter{w: w, remaining: limit}
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	total := len(p)
	if l.truncated {
		return total, nil
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
		l.truncated = true
	}
	if len(p) > 0 {
		n, err := l.w.Write(p)
		l.remaining -= int64(n)
		if err != nil {
			return n, err
		}
	}
	if l.truncated {
		if _, err := io.WriteString(l.w, truncationNotice); err != nil {
			return total, err
		}
	}
	return total, nil
}
