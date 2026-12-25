package main

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/notify"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/worker"
)

func main() {
	cfg, err := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel})).With("role", "worker")
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	if cfg.WorkerID == "" {
		host, _ := os.Hostname()
		cfg.WorkerID = identity(host)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = run(ctx, cfg, logger)
	stop()
	if err != nil {
		logger.Error("worker failed", "worker_id", cfg.WorkerID, "error", err)
		os.Exit(1)
	}
	logger.Info("worker stopped", "worker_id", cfg.WorkerID)
}

func identity(host string) string {
	if len(host) > 64 || !job.ValidWorkerID(host) {
		host = "worker"
	}
	return host + "-" + rand.Text()
}

func run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if cfg.LeaseDuration <= 100*time.Millisecond {
		return errors.New("worker requires LEASE_DURATION above the 100ms completion reserve")
	}
	startup, cancel := context.WithTimeout(ctx, cfg.DBStartupTimeout)
	defer cancel()
	pool, err := postgres.Open(startup, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer postgres.CloseAtExit(ctx, pool.Close, cfg.ShutdownTimeout, logger)()
	err = postgres.Migrate(startup, pool)
	cancel()
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	executor := worker.NewHTTPExecutor(cfg.WorkerConcurrency, cfg.WorkerAllowlist)
	defer executor.Close()
	ctx, join, err := observability.Start(ctx, cfg.WorkerMetricsAddr, pool, 0, 0, cfg.ShutdownTimeout, logger)
	if err != nil {
		return err
	}
	defer join()
	subscription, err := notify.Subscribe(ctx, cfg, logger.With("component", "worker"))
	if err != nil {
		return err
	}
	defer subscription.Close()
	observability.Ready(ctx)
	logger.Info("worker started", "worker_id", cfg.WorkerID, "concurrency", cfg.WorkerConcurrency, "poll_interval", cfg.PollInterval)
	worker.RunWithWakeups(ctx, postgres.NewJobs(pool), executor, cfg, logger, subscription.Wakeups())
	return nil
}
