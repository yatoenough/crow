package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/yatoenough/crow/internal/config"
	"github.com/yatoenough/crow/internal/cron"
	"github.com/yatoenough/crow/internal/db"
	"github.com/yatoenough/crow/internal/logger"
	"github.com/yatoenough/crow/internal/server"
)

const shutdownTimeout = 10 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(".env")
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	var lvl slog.LevelVar
	if err := lvl.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return fmt.Errorf("LOG_LEVEL=%q: %w", cfg.LogLevel, err)
	}

	log := logger.NewLogger(cfg.EnvMode, &lvl)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	database, err := db.Open(ctx, filepath.Join(cfg.DataDir, "crow.db"))
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			slog.Error("close db", "err", err)
		}
	}()

	logFiles, err := cron.NewLogFiles(filepath.Join(cfg.DataDir, "logs"))
	if err != nil {
		return err
	}
	defer func() { _ = logFiles.Close() }()

	sched := cron.NewScheduler(database, logFiles, log, cron.SchedulerConfig{
		Workers:     cfg.Workers,
		QueueSize:   cfg.QueueSize,
		JobTimeout:  cfg.JobTimeout,
		MaxLogBytes: cfg.MaxLogBytes,
		Retention:   cfg.LogRetention,
	})
	if err := sched.Start(ctx); err != nil {
		return fmt.Errorf("start scheduler: %w", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := sched.Stop(stopCtx); err != nil {
			slog.Error("stop scheduler", "err", err)
		}
	}()

	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	cronHandler := cron.NewHandler(database, sched, logFiles, log)
	srv := server.New(addr, log, cronHandler)

	errCh := make(chan error, 1)
	go func() {
		slog.Info("server listening", "addr", addr)
		errCh <- srv.Start()
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("server: %w", err)
	case <-ctx.Done():
		stop()
		slog.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("server: %w", err)
	}

	slog.Info("server stopped")
	return nil
}
