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

func TestRecoveryPasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := config.Config{SchedulerBatchSize: 1, RecoveryBatchSize: 2, SchedulerPollInterval: time.Second, SchedulerOperationTimeout: time.Second}
		start := time.Now()
		passes, hints := 0, 0
		failure := errors.New("unconfirmed")
		store := fake{
			promote: func(context.Context, int) (int64, error) {
				passes++
				if passes == 1 {
					return 0, failure
				}
				if passes == 2 {
					return 1, nil
				}
				return 0, nil
			},
			materialize: func(context.Context, int) (Result, error) {
				if passes == 1 {
					return Result{}, failure
				}
				if passes == 2 {
					return Result{Created: 1}, nil
				}
				return Result{}, nil
			},
			recovery: func(op context.Context, n int) (RecoveryResult, error) {
				deadline, ok := op.Deadline()
				if n != 2 || !ok || time.Until(deadline) != time.Second {
					t.Fatal("unbounded recovery")
				}
				switch passes {
				case 1, 2, 3:
					if time.Since(start) != time.Duration(passes-1)*time.Second {
						t.Fatal("pass timing")
					}
					return RecoveryResult{Pending: 2, Recovered: 2, Abandoned: 2}, nil
				case 4:
					return RecoveryResult{DeadLetter: 1, Recovered: 1, Abandoned: 1}, nil
				case 5:
					return RecoveryResult{}, nil
				case 6:
					return RecoveryResult{Pending: 1}, failure
				case 7:
					<-op.Done()
					return RecoveryResult{}, op.Err()
				default:
					cancel()
					<-op.Done()
					return RecoveryResult{}, op.Err()
				}
			},
		}
		RunWithPublisher(ctx, store, cfg, slog.New(slog.DiscardHandler), func(context.Context) {
			hints++
			if passes != hints {
				t.Error("unexpected notification")
			}
		})
		if hints != 3 || passes != 8 {
			t.Fatal(passes, hints)
		}
	})
}
