package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricsPhaseCommits(t *testing.T) {
	for _, err := range []error{nil, errors.New("rollback")} {
		ctx, cancel := context.WithCancel(t.Context())
		m := observability.New(nil)
		store := fake{
			promote:     func(context.Context, int) (int64, error) { return 4, err },
			retry:       func(context.Context, int) (int64, error) { return 3, err },
			materialize: func(context.Context, int) (Result, error) { return Result{Created: 2}, err },
			recovery: func(context.Context, int) (RecoveryResult, error) {
				cancel()
				return RecoveryResult{Pending: 1, DeadLetter: 2, Abandoned: 3, Recovered: 3}, err
			},
		}
		Run(observability.With(ctx, m), store, config.Config{SchedulerOperationTimeout: time.Second}, slog.New(slog.DiscardHandler))
		cancel()
		v := testutil.ToFloat64
		n := 1.0
		if err != nil {
			n = 0
		}
		if v(m.Created) != 2 || v(m.Promoted) != 4*n || v(m.PromotedRetries) != 3*n || v(m.Abandoned) != 3*n || v(m.Recovered.WithLabelValues("pending")) != n || v(m.Dead.WithLabelValues("recovery")) != 2*n || v(m.PhaseErrors.WithLabelValues("recurring")) != 1-n {
			t.Fatal("incorrect partial or atomic batch accounting")
		}
	}
}
