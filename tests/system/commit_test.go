package system

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
	"github.com/pritishsharma2006/ChronoMesh/internal/worker"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// Intercept only this test's own plaintext pgx connection. Wait for the
// server's CommandComplete(COMMIT) before closing it without delivering
// that response to pgx. A rollback or an earlier disconnect fails the test.
type lostAck struct {
	net.Conn
	armed, observed *atomic.Bool
	committing      atomic.Bool
}

func (c *lostAck) Write(p []byte) (int, error) {
	if c.armed.Load() && string(p) == "Q\x00\x00\x00\x0bcommit\x00" {
		c.committing.Store(true)
	}
	return c.Conn.Write(p)
}
func (c *lostAck) Read(p []byte) (int, error) {
	if !c.committing.Load() {
		return c.Conn.Read(p)
	}
	var msg [12]byte
	_, err := io.ReadFull(c.Conn, msg[:])
	c.observed.Store(err == nil && string(msg[:]) == "C\x00\x00\x00\x0bCOMMIT\x00")
	c.Conn.Close()
	return 0, io.ErrUnexpectedEOF
}

type onceExecutor struct {
	armed atomic.Bool
	calls atomic.Int32
}

func (e *onceExecutor) Execute(context.Context, postgres.ClaimedJob) job.ExecutionResult {
	e.calls.Add(1)
	e.armed.Store(true)
	return job.ExecutionResult{HTTPStatus: 204}
}

type stopAfterCompletion struct {
	*postgres.Jobs
	stop context.CancelFunc
}

func (s stopAfterCompletion) CompleteWithDecision(ctx context.Context, c postgres.ClaimedJob, r job.ExecutionResult) (job.Completion, error) {
	defer s.stop()
	return s.Jobs.CompleteWithDecision(ctx, c, r)
}

func TestLostCompletionAcknowledgement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dsn := testdb.Isolated(t, ctx)
	observer := pool(t, ctx, dsn)
	must(t, postgres.Migrate(ctx, observer))
	_, err := observer.Exec(ctx, `INSERT INTO jobs(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status)
 VALUES ('ack','https://example.org','POST','{}',2,1,2,5000,'pending')`)
	must(t, err)
	cfg, err := pgxpool.ParseConfig(dsn)
	must(t, err)
	// Fail closed on TLS configurations rather than weakening connection security.
	if cfg.ConnConfig.TLSConfig != nil {
		t.Fatal("requires isolated plaintext TEST_DATABASE_URL with sslmode=disable")
	}
	dial := cfg.ConnConfig.DialFunc
	e := new(onceExecutor)
	var observed atomic.Bool
	cfg.ConnConfig.DialFunc = func(c context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(c, network, addr)
		if err != nil {
			return nil, err
		}
		return &lostAck{Conn: conn, armed: &e.armed, observed: &observed}, nil
	}
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	defer p.Close()
	m := observability.New(p)
	run, stop := context.WithCancel(observability.With(ctx, m))
	defer stop()
	worker.Run(run, stopAfterCompletion{postgres.NewJobs(p), stop}, e, config.Config{WorkerID: "lost-ack", WorkerConcurrency: 1, LeaseDuration: time.Minute, HeartbeatInterval: 10 * time.Second, PollInterval: time.Second, ShutdownTimeout: time.Second}, slog.New(slog.DiscardHandler))
	must(t, ctx.Err())
	var ok bool
	must(t, observer.QueryRow(ctx, "SELECT status='succeeded' AND attempt_count=1 FROM jobs").Scan(&ok))
	v := testutil.ToFloat64
	if !ok || !observed.Load() || e.calls.Load() != 1 || v(m.Unconfirmed) != 1 || v(m.Completions.WithLabelValues("succeeded")) != 0 || v(m.Executions.WithLabelValues("success")) != 1 {
		t.Fatalf("durable=%v intercepted=%v calls=%d unconfirmed=%g", ok, observed.Load(), e.calls.Load(), v(m.Unconfirmed))
	}
	must(t, check(ctx, observer))
}
