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

func TestScheduleNotifications(t *testing.T) {
	failure := errors.New("rollback")
	for _, tc := range []struct {
		name         string
		promoted     int64
		promotionErr error
		result       Result
		recurringErr error
		want         int
	}{
		{"empty", 0, nil, Result{}, nil, 0},
		{"existing", 0, nil, Result{Existing: 3, Disabled: 1}, nil, 0},
		{"promotion", 4, nil, Result{}, nil, 1},
		{"materialized", 0, nil, Result{Created: 3}, nil, 1},
		{"coalesced", 2, nil, Result{Created: 3}, nil, 1},
		{"rolled back", 0, failure, Result{}, failure, 0},
		{"unconfirmed promotion", 1, failure, Result{}, nil, 0},
		{"promotion only", 1, nil, Result{}, failure, 1},
		{"partial recurring", 0, failure, Result{Created: 1}, failure, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				passes, calls := 0, 0
				store := fake{
					promote: func(context.Context, int) (int64, error) {
						passes++
						if passes > 1 {
							cancel()
						}
						return tc.promoted, tc.promotionErr
					},
					materialize: func(context.Context, int) (Result, error) { return tc.result, tc.recurringErr },
				}
				cfg := config.Config{SchedulerPollInterval: time.Second, SchedulerOperationTimeout: time.Second}
				RunWithPublisher(ctx, store, cfg, slog.New(slog.DiscardHandler), func(context.Context) { calls++ })
				if calls != tc.want || passes != 2 {
					t.Fatalf("published %d times", calls)
				}
			})
		})
	}
}
