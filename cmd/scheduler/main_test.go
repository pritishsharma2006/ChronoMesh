package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

// Cancel after the initial pass commits, without a timing-dependent sleep.
type passObserver struct {
	slog.Handler
	stop context.CancelFunc
}

func (o passObserver) Handle(_ context.Context, record slog.Record) error {
	if record.Message == "scheduler pass" {
		o.stop()
	}
	return nil
}

func TestPostgresSchedulerLifecycle(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	cfg := config.Config{DatabaseURL: testdb.Isolated(t, ctx), DBMaxConns: 1, DBStartupTimeout: 5 * time.Second,
		SchedulerBatchSize: 1, RecoveryBatchSize: 1, SchedulerPollInterval: time.Hour, SchedulerOperationTimeout: 2 * time.Second}
	observer, err := postgres.Open(ctx, cfg.DatabaseURL, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	for pass := range 2 {
		runCtx, cancel := context.WithCancel(ctx)
		log := slog.New(passObserver{slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}), cancel})
		err := run(runCtx, cfg, log)
		cancel()
		if err != nil || ctx.Err() != nil {
			t.Fatalf("pass %d: %v, %v", pass, err, ctx.Err())
		}
		if pass == 0 {
			// The first startup created the schema. Leave one due job for the restart.
			_, err = observer.Exec(ctx, `INSERT INTO jobs(name,target_url,method,payload,max_attempts,
 initial_backoff_ms,max_backoff_ms,timeout_ms,status)
 VALUES ('restart','https://example.org','POST','{}',1,1,1,1,'scheduled')`)
			if err != nil {
				t.Fatal("startup did not apply migrations")
			}
		}
	}
	var status string
	if err := observer.QueryRow(ctx, "SELECT status FROM jobs").Scan(&status); err != nil || status != "pending" {
		t.Fatal("scheduler did not resume")
	}
}
