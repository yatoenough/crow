package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/yatoenough/crow/internal/cron"
	"github.com/yatoenough/crow/internal/middleware"
)

type Server struct {
	httpServer *http.Server
}

func New(addr string, log *slog.Logger, cronHandler *cron.Handler) *Server {
	mux := http.NewServeMux()
	cronHandler.RegisterRoutes(mux)

	return &Server{
		httpServer: &http.Server{
			Addr:              addr,
			Handler:           middleware.Logging(log)(mux),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      60 * time.Second,
			IdleTimeout:       120 * time.Second,
		},
	}
}

func (s *Server) Start() error {
	if err := s.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}
