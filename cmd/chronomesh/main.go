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
	"syscall"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/api"
	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/notify"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

func main() {
	cfg, err := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel})).With("role", "api")
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = run(ctx, cfg, logger)
	stop()
	if err != nil {
		logger.Error("server failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	startup, cancel := context.WithTimeout(ctx, cfg.DBStartupTimeout)
	defer cancel()
	pool, err := postgres.Open(startup, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer postgres.CloseAtExit(ctx, pool.Close, cfg.ShutdownTimeout, logger)()
	if err = postgres.Migrate(startup, pool); err != nil {
		return err
	}
	cancel()
	publisher, err := notify.NewPublisher(cfg, logger.With("component", "api"))
	if err != nil {
		return err
	}
	defer publisher.Close()
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	ctx, join, err := observability.Start(ctx, cfg.APIMetricsAddr, pool, cfg.SnapshotInterval, cfg.SnapshotTimeout, cfg.ShutdownTimeout, logger)
	if err != nil {
		ln.Close()
		return err
	}
	defer join()
	logger.Info("listening", "environment", cfg.AppEnv, "address", ln.Addr().String())
	routes := api.NewWithPublisher(postgres.NewJobs(pool), postgres.NewSchedules(pool), cfg.JobTimeout, logger, publisher.Publish)
	return serve(ctx, ln, cfg.ShutdownTimeout, pool.Ping, routes)
}

func readiness(ping func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		w.Header().Set("Content-Type", "application/json")
		if ping(ctx) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintln(w, `{"status":"unavailable"}`)
			return
		}
		fmt.Fprintln(w, `{"status":"ok"}`)
	}
}

func serve(ctx context.Context, ln net.Listener, timeout time.Duration, ping func(context.Context) error, routes http.Handler) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintln(w, `{"status":"ok"}`)
	})
	mux.HandleFunc("GET /readyz", readiness(func(check context.Context) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := ping(check); err != nil {
			return err
		}
		return ctx.Err()
	}))
	for _, path := range []string{"/healthz", "/readyz"} {
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Allow", "GET, HEAD")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusMethodNotAllowed)
			fmt.Fprintln(w, `{"error":{"code":"method_not_allowed","message":"method not allowed"}}`)
		})
	}
	mux.Handle("/api", routes)
	mux.Handle("/api/", routes)
	server := &http.Server{
		Handler:           observability.From(ctx).HTTP(mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	observability.Ready(ctx)
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			server.Close()
			return fmt.Errorf("shutdown: %w", err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
