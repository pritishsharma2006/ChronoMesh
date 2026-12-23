package worker

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

func TestWorkerWakeups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := workerConfig()
		cfg.PollInterval = time.Hour
		wake := make(chan struct{}, 1)
		done := make(chan struct{})
		release := make(chan struct{})
		var limits []int
		s := testStore{claim: func(_ context.Context, n int) ([]postgres.ClaimedJob, error) {
			limits = append(limits, n)
			if len(limits) == 2 {
				return []postgres.ClaimedJob{testClaim(), testClaim()}, nil
			}
			return nil, nil
		}, complete: func(context.Context, job.ExecutionResult) error { return nil }}
		exec := execFunc(func(ctx context.Context, _ postgres.ClaimedJob) job.ExecutionResult {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return job.ExecutionResult{HTTPStatus: 204}
		})
		go func() { RunWithWakeups(ctx, s, exec, cfg, slog.New(slog.DiscardHandler), wake); close(done) }()
		synctest.Wait()
		wake <- struct{}{}
		synctest.Wait()
		for range 10000 {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if !slices.Equal(limits, []int{2, 2}) || len(wake) != 1 {
			t.Fatal("wake while full", limits)
		}
		release <- struct{}{}
		synctest.Wait()
		if !slices.Equal(limits, []int{2, 2, 1}) || len(wake) != 0 {
			t.Fatal("replenishment", limits)
		}
		cancel()
		close(release)
		<-done
	})
}

func TestWorkerFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := workerConfig()
		cfg.PollInterval = 250 * time.Millisecond
		wake := make(chan struct{}, 1)
		done := make(chan struct{})
		start := time.Now()
		var times []int64
		s := testStore{claim: func(context.Context, int) ([]postgres.ClaimedJob, error) {
			times = append(times, time.Since(start).Milliseconds())
			if len(times) == 2 {
				return nil, postgres.ErrUnavailable
			}
			return nil, nil
		}}
		go func() { RunWithWakeups(ctx, s, nil, cfg, slog.New(slog.DiscardHandler), wake); close(done) }()
		synctest.Wait()
		// Force a failed notification scan. A sustained stream cannot advance
		// its retry, monopolize the dispatcher or push out the 250ms fallback.
		for i := 0; i < 128; i++ {
			select {
			case wake <- struct{}{}:
			default:
			}
			synctest.Wait()
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
		}
		cancel()
		<-done
		if !slices.Equal(times, []int64{0, 0, 1000, 1000, 1100, 1200, 1250}) {
			t.Fatal("claim times", times)
		}
	})
}
