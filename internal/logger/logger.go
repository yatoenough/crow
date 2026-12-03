package logger

import (
	"log/slog"
	"os"
	"time"
)

func NewLogger(env string, lvl *slog.LevelVar) *slog.Logger {
	opts := &slog.HandlerOptions{
		Level:     lvl,
		AddSource: env != "production",
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 {
				switch a.Key {
				case slog.TimeKey:
					a.Value = slog.TimeValue(a.Value.Time().UTC().Truncate(time.Millisecond))
				case slog.MessageKey:
					a.Key = "message"
				}
			}
			return a
		},
	}

	var h slog.Handler
	if env == "production" {
		h = slog.NewJSONHandler(os.Stdout, opts)
	} else {
		h = slog.NewTextHandler(os.Stderr, opts)
	}
	return slog.New(h)
}
