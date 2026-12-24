package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/notify"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
)

func main() {
	cfg, err := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel})).With("role", "scheduler")
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, logger) }()
	select {
	case err = <-done:
	case <-ctx.Done():
		timer := time.NewTimer(cfg.ShutdownTimeout)
		select {
		case err = <-done:
		case <-timer.C:
			err = errors.New("shutdown timeout")
		}
		timer.Stop()
	}
	stop()
	if err != nil {
		logger.Error("scheduler failed", "error", err)
		os.Exit(1)
	}
	logger.Info("scheduler stopped")
}

func run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	startup, cancel := context.WithTimeout(ctx, cfg.DBStartupTimeout)
	defer cancel()
	pool, err := postgres.Open(startup, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer pool.Close()
	err = postgres.Migrate(startup, pool)
	cancel()
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	publisher, err := notify.NewPublisher(cfg, logger.With("component", "scheduler"))
	if err != nil {
		return err
	}
	defer publisher.Close()
	ctx, join, err := observability.Start(ctx, cfg.SchedulerMetricsAddr, pool, 0, 0, cfg.ShutdownTimeout, logger)
	if err != nil {
		return err
	}
	defer join()
	observability.Ready(ctx)
	logger.Info("scheduler started", "poll_interval", cfg.SchedulerPollInterval, "batch_size", cfg.SchedulerBatchSize)
	scheduler.RunWithPublisher(ctx, postgres.NewSchedules(pool), cfg, logger, publisher.Publish)
	return nil
}
