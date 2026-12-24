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

func TestRetryPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := config.Config{SchedulerBatchSize: 3, SchedulerPollInterval: time.Second, SchedulerOperationTimeout: time.Second}
		start := time.Now()
		passes, hints, recoveries := 0, 0, 0
		rollback := errors.New("rollback")
		f := fake{
			promote: func(context.Context, int) (int64, error) {
				passes++
				if passes == 1 {
					return 0, rollback
				}
				if passes == 2 {
					return 1, nil
				}
				return 0, nil
			},
			retry: func(op context.Context, n int) (int64, error) {
				end, ok := op.Deadline()
				if !ok || time.Until(end) != time.Second || n != 3 {
					t.Fatal("unbounded promotion")
				}
				switch passes {
				case 1, 2, 3:
					if time.Since(start) != time.Duration(passes-1)*time.Second {
						t.Fatal("pass timing")
					}
					return 3, nil
				case 4:
					return 0, nil
				case 5:
					return 1, rollback
				case 6:
					<-op.Done()
					return 0, op.Err()
				default:
					cancel()
					<-op.Done()
					return 0, op.Err()
				}
			},
			materialize: func(context.Context, int) (Result, error) {
				if passes == 2 {
					return Result{Created: 1}, nil
				}
				return Result{}, nil
			},
			recovery: func(context.Context, int) (RecoveryResult, error) {
				recoveries++
				if passes == 2 {
					return RecoveryResult{Recovered: 1, Pending: 1, Abandoned: 1}, nil
				}
				return RecoveryResult{}, nil
			},
		}
		RunWithPublisher(ctx, f, cfg, slog.New(slog.DiscardHandler), func(context.Context) {
			hints++
			if hints != passes {
				t.Error("unexpected hint")
			}
		})
		if hints != 3 || recoveries != 6 || passes != 7 {
			t.Fatal(hints, recoveries, passes)
		}
	})
}
