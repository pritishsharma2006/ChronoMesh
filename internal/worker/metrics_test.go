package worker

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestShutdownBudgetDuringClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := time.Now()
		var interrupted, cleanup time.Duration
		calls := 0
		store := testStore{
			claim: func(context.Context, int) ([]postgres.ClaimedJob, error) {
				calls++
				if calls == 1 {
					return []postgres.ClaimedJob{testClaim()}, nil
				}
				cancel()
				time.Sleep(3500 * time.Millisecond)
				return nil, context.Canceled
			},
			complete: func(db context.Context, r job.ExecutionResult) error {
				if r.Failure != job.Interrupted || db.Err() != nil {
					t.Error("no cleanup opportunity")
				}
				<-db.Done()
				cleanup = time.Since(started)
				return db.Err()
			},
		}
		Run(ctx, store, execFunc(func(work context.Context, _ postgres.ClaimedJob) job.ExecutionResult {
			<-work.Done()
			interrupted = time.Since(started)
			return job.ExecutionResult{Failure: job.Interrupted}
		}), workerConfig(), slog.New(slog.DiscardHandler))
		// Cancellation occurs on the second poll, one second into the run.
		if calls != 2 || interrupted != 5*time.Second || cleanup != 6*time.Second {
			t.Fatal(calls, interrupted, cleanup)
		}
	})
}

func TestMetricsExecutionFailure(t *testing.T) {
	m := observability.New(nil)
	ctx := observability.With(t.Context(), m)
	for _, code := range []int{503, 400} {
		process(ctx, ctx, ctx, testStore{complete: func(context.Context, job.ExecutionResult) error { return nil }}, execFunc(func(context.Context, postgres.ClaimedJob) job.ExecutionResult {
			return job.ExecutionResult{HTTPStatus: code, Failure: job.HTTPStatus}
		}), testClaim(), time.Now(), workerConfig(), slog.New(slog.DiscardHandler))
	}
	v := testutil.ToFloat64
	if v(m.Executions.WithLabelValues("http_status")) != 2 || v(m.Retries) != 1 || v(m.Dead.WithLabelValues("execution")) != 1 || v(m.Completions.WithLabelValues("dead_letter")) != 1 {
		t.Fatal("wrong failure totals")
	}
}
