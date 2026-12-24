package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
)

func (f fake) RecoverExpiredJobs(ctx context.Context, n int) (RecoveryResult, error) {
	if f.recovery == nil {
		return RecoveryResult{}, nil
	}
	return f.recovery(ctx, n)
}

func (f fake) PromoteDueRetries(ctx context.Context, n int) (int64, error) {
	if f.retry == nil {
		return 0, nil
	}
	return f.retry(ctx, n)
}

type fake struct {
	retry       func(context.Context, int) (int64, error)
	recovery    func(context.Context, int) (RecoveryResult, error)
	promote     func(context.Context, int) (int64, error)
	materialize func(context.Context, int) (Result, error)
}

func (f fake) PromoteDue(ctx context.Context, n int) (int64, error) { return f.promote(ctx, n) }
func (f fake) MaterializeDue(ctx context.Context, n int) (Result, error) {
	return f.materialize(ctx, n)
}

func TestLoopRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		cfg := config.Config{SchedulerBatchSize: 7, SchedulerPollInterval: 50 * time.Millisecond, SchedulerOperationTimeout: time.Second}
		start := time.Now()
		var promotions, passes int
		check := func(ctx context.Context, n int) {
			if d, ok := ctx.Deadline(); !ok || d.Sub(time.Now()) != cfg.SchedulerOperationTimeout || n != 7 {
				t.Fatal("unbounded pass")
			}
		}
		store := fake{
			promote: func(ctx context.Context, n int) (int64, error) {
				check(ctx, n)
				if promotions != passes {
					t.Fatal("overlapping passes")
				}
				promotions++
				if promotions == 1 {
					return 0, errors.New("temporary")
				}
				return 1, nil
			},
			materialize: func(ctx context.Context, n int) (Result, error) {
				check(ctx, n)
				passes++
				switch passes {
				case 1:
					if !time.Now().Equal(start) {
						t.Fatal("first pass delayed")
					}
				case 2:
					if time.Since(start) < time.Second {
						t.Fatal("no failure backoff")
					}
				case 3:
					stop()
				}
				return Result{Created: 1}, nil
			},
		}
		Run(ctx, store, cfg, slog.New(slog.DiscardHandler))
		if promotions != 3 || passes != 3 || time.Since(start) != time.Second+cfg.SchedulerPollInterval {
			t.Fatal("recovery or cancellation failed")
		}
	})
}

func TestCancelInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := config.Config{SchedulerBatchSize: 1, SchedulerOperationTimeout: time.Minute, SchedulerPollInterval: time.Second}
		entered := make(chan struct{})
		done := make(chan struct{})
		store := fake{promote: func(ctx context.Context, _ int) (int64, error) {
			close(entered)
			<-ctx.Done()
			return 0, ctx.Err()
		}}
		go func() { Run(ctx, store, cfg, slog.New(slog.DiscardHandler)); close(done) }()
		<-entered
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("shutdown did not interrupt the active pass")
		}
	})
}
