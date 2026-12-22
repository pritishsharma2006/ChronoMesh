package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

func TestIdentity(t *testing.T) {
	for _, host := range []string{"localhost", "", strings.Repeat("x", 200), "bad\nhost"} {
		first := identity(host)
		if !job.ValidWorkerID(first) || first == identity(host) {
			t.Fatal("generated worker ID")
		}
	}
	if run(t.Context(), config.Config{LeaseDuration: 100 * time.Millisecond}, slog.Default()) == nil {
		t.Fatal("accepted unusable lease")
	}
}

func TestPostgresWorkerLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := config.Config{WorkerID: identity("host"), WorkerConcurrency: 1, PollInterval: time.Second, LeaseDuration: time.Minute, ShutdownTimeout: time.Second, DBStartupTimeout: 3 * time.Second, DBMaxConns: 2, DatabaseURL: testdb.Isolated(t, ctx)}
	logger := slog.New(slog.NewTextHandler(startSignal{cancel}, nil))
	if err := run(ctx, cfg, logger); err != nil || ctx.Err() != context.Canceled {
		t.Fatal("worker did not start and shut down cleanly", err)
	}
}

type startSignal struct{ cancel context.CancelFunc }

func (s startSignal) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "worker started") {
		s.cancel()
	}
	return len(p), nil
}
