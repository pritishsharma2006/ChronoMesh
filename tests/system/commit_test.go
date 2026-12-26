package system

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"sync"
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
	mu              sync.Mutex
	reader          *bufio.Reader
	remaining       int
	dropped         bool
}

func (c *lostAck) Read(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dropped {
		return 0, net.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	if c.reader == nil {
		c.reader = bufio.NewReader(c.Conn)
	}
	if c.remaining == 0 {
		// Plaintext backend frames have a type and a length including the
		// length field itself. Never forward bytes from the next frame.
		header, err := c.reader.Peek(5)
		if err != nil {
			return 0, err
		}
		size := int32(binary.BigEndian.Uint32(header[1:]))
		if size < 4 {
			return 0, io.ErrUnexpectedEOF
		}
		// The sole worker arms after its claim. The completion transaction
		// is the only subsequent commit. Its server tag is authoritative
		// regardless of how the client wrote the query.
		if c.armed.Load() && header[0] == 'C' && size == 11 {
			frame, err := c.reader.Peek(12)
			if err != nil {
				return 0, err
			}
			if string(frame[5:]) == "COMMIT\x00" {
				// pgx may drain the socket during asynchronous cleanup.
				// Publish once before closing and never expose buffered bytes.
				c.observed.Store(true)
				c.dropped = true
				c.Conn.Close()
				return 0, io.ErrUnexpectedEOF
			}
		}
		c.remaining = int(size) + 1
	}
	n, err := c.reader.Read(p[:min(len(p), c.remaining)])
	c.remaining -= n
	return n, err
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
