package system

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

//go:embed invariants.sql
var invariants string

func check(ctx context.Context, p *pgxpool.Pool) error {
	var issue string
	err := p.QueryRow(ctx, invariants).Scan(&issue)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("durable invariant: %s", issue)
}
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func pool(t *testing.T, ctx context.Context, dsn string) *pgxpool.Pool {
	t.Helper()
	p, err := postgres.Open(ctx, dsn, 4)
	must(t, err)
	t.Cleanup(p.Close)
	return p
}

func TestConcurrentLifecycle(t *testing.T) {
	n, trials := 80, 1
	if os.Getenv("CM_STRESS") == "1" {
		n, trials = 1000, 5
	}
	for i := 1; i <= trials; i++ {
		t.Run(fmt.Sprintf("trial-%d", i), func(t *testing.T) { stress(t, n) })
	}
}

func stress(t *testing.T, n int) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	dsn := testdb.Isolated(t, ctx)
	p := pool(t, ctx, dsn)
	must(t, postgres.Migrate(ctx, p))
	// Include a delayed cohort, cancellation contenders and recoverable owners.
	_, err := p.Exec(ctx, `INSERT INTO jobs(name,target_url,method,payload,priority,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status)
 SELECT i::text,'https://example.org','POST','{}',i%11,3,4,8,5000,
 CASE WHEN i%4=0 THEN 'scheduled' ELSE 'pending' END FROM generate_series(1,$1::int)i`, n)
	must(t, err)
	_, err = p.Exec(ctx, `INSERT INTO recurring_schedules(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,cron_expression,next_run_at)
 SELECT 'annual','https://example.org','POST','{}',1,4,8,5000,'0 0 1 1 *',now()-interval '1 second' FROM generate_series(1,8)`)
	must(t, err)
	jobs := postgres.NewJobs(p)
	stale, err := jobs.Claim(ctx, "stale", 8, time.Minute)
	must(t, err)
	if len(stale) != 8 {
		t.Fatal("missing stale fixture")
	}
	_, err = p.Exec(ctx, "UPDATE jobs SET lease_expires_at=now() WHERE status='running'")
	must(t, err)
	must(t, check(ctx, p))
	rows, err := p.Query(ctx, "SELECT id::text FROM jobs WHERE name::int%10=0")
	must(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	must(t, err)
	var wg sync.WaitGroup
	var claims, cancelled, observed atomic.Int64
	var seen sync.Map
	gate := make(chan struct{})
	run := func(fn func() error) {
		wg.Go(func() {
			<-gate
			if err := fn(); err != nil {
				t.Error(err)
				cancel()
			}
		})
	}
	var stop atomic.Bool
	for i := range 8 {
		r := postgres.NewJobs(pool(t, ctx, dsn))
		run(func() error {
			for !stop.Load() && ctx.Err() == nil {
				batch, err := r.Claim(ctx, fmt.Sprintf("worker-%d", i), i+1, time.Minute)
				if err != nil {
					return err
				}
				if len(batch) > i+1 {
					return errors.New("slot overflow")
				}
				if len(batch) == 0 {
					time.Sleep(5 * time.Millisecond)
				}
				for _, c := range batch {
					if _, dup := seen.LoadOrStore([2]string{c.JobID, fmt.Sprint(c.AttemptNumber)}, true); dup || c.StartedAt.Before(c.ScheduledAt) {
						return errors.New("early or duplicate claim")
					}
					claims.Add(1)
					result := job.ExecutionResult{HTTPStatus: 204}
					if c.Priority == 3 && c.AttemptNumber == 1 {
						result = job.ExecutionResult{HTTPStatus: 503, Failure: job.HTTPStatus}
					}
					if err = r.Complete(ctx, c, result); err != nil {
						return err
					}
				}
			}
			return ctx.Err()
		})
	}
	for range 2 {
		s := postgres.NewSchedules(pool(t, ctx, dsn))
		run(func() error {
			for !stop.Load() && ctx.Err() == nil {
				if _, err := s.PromoteDue(ctx, 13); err != nil {
					return err
				}
				if _, err := s.PromoteDueRetries(ctx, 7); err != nil {
					return err
				}
				if _, err := s.MaterializeDue(ctx, 3); err != nil {
					return err
				}
				if _, err := s.RecoverExpiredJobs(ctx, 3); err != nil {
					return err
				}
				time.Sleep(5 * time.Millisecond)
			}
			return ctx.Err()
		})
	}
	run(func() error {
		for _, id := range ids {
			_, err := jobs.Cancel(ctx, id)
			if err == nil {
				cancelled.Add(1)
			} else if !errors.Is(err, postgres.ErrConflict) {
				return err
			}
		}
		return nil
	})
	close(gate)
	var done int
	for ctx.Err() == nil {
		if err = check(ctx, p); err != nil {
			break
		}
		observed.Add(1)
		err = p.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE status IN ('succeeded','cancelled')").Scan(&done)
		if err != nil || done == n+8 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()
	must(t, err)
	must(t, ctx.Err())
	must(t, check(ctx, p))
	for _, c := range stale {
		if err := jobs.Complete(ctx, c, job.ExecutionResult{HTTPStatus: 200}); err != postgres.ErrOwnershipLost {
			t.Fatal("stale completion", err)
		}
	}
	batch, err := jobs.Claim(ctx, "final", 100, time.Minute)
	must(t, err)
	var total, attempts, abandoned, cancels, invalid int64
	must(t, p.QueryRow(ctx, `SELECT count(*),sum(attempt_count),(SELECT count(*) FROM job_attempts WHERE status='abandoned'),count(*) FILTER(WHERE status='cancelled'),
 count(*) FILTER(WHERE status='succeeded' AND attempt_count<>CASE WHEN priority=3 OR EXISTS(SELECT FROM job_attempts WHERE job_id=jobs.id AND status='abandoned') THEN 2 ELSE 1 END) FROM jobs`).Scan(&total, &attempts, &abandoned, &cancels, &invalid))
	if total != int64(n+8) || attempts != claims.Load()+8 || abandoned != 8 || len(batch) != 0 || cancels != cancelled.Load() || invalid != 0 {
		t.Fatal(total, attempts, abandoned, cancels, invalid)
	}
	t.Logf("jobs=%d attempts=%d cancelled=%d abandoned=%d checks=%d", total, attempts, cancels, abandoned, observed.Load())
}
