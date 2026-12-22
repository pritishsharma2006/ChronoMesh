package worker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

type testStore struct {
	claim    func(context.Context, int) ([]postgres.ClaimedJob, error)
	complete func(context.Context, job.ExecutionResult) error
}

func (s testStore) Claim(ctx context.Context, _ string, n int, _ time.Duration) ([]postgres.ClaimedJob, error) {
	return s.claim(ctx, n)
}
func (s testStore) Complete(ctx context.Context, _ postgres.ClaimedJob, r job.ExecutionResult) error {
	return s.complete(ctx, r)
}

type execFunc func(context.Context, postgres.ClaimedJob) job.ExecutionResult

func (f execFunc) Execute(ctx context.Context, c postgres.ClaimedJob) job.ExecutionResult {
	return f(ctx, c)
}

func workerConfig() config.Config {
	return config.Config{WorkerID: "worker", WorkerConcurrency: 2, PollInterval: time.Second, LeaseDuration: 30 * time.Second, ShutdownTimeout: 5 * time.Second}
}
func testClaim() postgres.ClaimedJob {
	return postgres.ClaimedJob{JobID: "id", WorkerID: "worker", ClaimToken: "SECRET", StartedAt: time.Now(), LeaseExpiresAt: time.Now().Add(30 * time.Second), AttemptNumber: 1,
		Task: job.Task{Name: "task", Method: "POST", TargetURL: "https://example.org/SECRET", Payload: []byte(`{"SECRET":true}`), TimeoutMS: 300000, RetryPolicy: job.RetryPolicy{MaxAttempts: 3, InitialBackoffMS: 100, MaxBackoffMS: 500}}}
}

func TestPoolCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var limits []int
		release := make(chan struct{})
		started := make(chan struct{}, 4)
		recorded := make(chan struct{}, 4)
		s := testStore{claim: func(_ context.Context, n int) ([]postgres.ClaimedJob, error) {
			limits = append(limits, n)
			switch len(limits) {
			case 1:
				return []postgres.ClaimedJob{testClaim(), testClaim()}, nil
			case 2:
				return []postgres.ClaimedJob{testClaim()}, nil
			}
			return nil, nil
		}, complete: func(ctx context.Context, r job.ExecutionResult) error {
			if ctx.Err() != nil || r.HTTPStatus != 200 {
				t.Error("invalid completion")
			}
			recorded <- struct{}{}
			return errors.New("SECRET")
		}}
		execute := execFunc(func(ctx context.Context, c postgres.ClaimedJob) job.ExecutionResult {
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				t.Error("early cancellation")
			}
			return job.ExecutionResult{HTTPStatus: 200, Response: "SECRET"}
		})
		var logs bytes.Buffer
		done := make(chan struct{})
		go func() { Run(ctx, s, execute, workerConfig(), slog.New(slog.NewJSONHandler(&logs, nil))); close(done) }()
		synctest.Wait()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if len(started) != 2 || !slices.Equal(limits, []int{2}) {
			t.Fatal("overclaimed while full", limits)
		}
		release <- struct{}{}
		synctest.Wait()
		if len(started) != 3 || !slices.Equal(limits, []int{2, 1}) {
			t.Fatal("did not replenish single slot", limits)
		}
		cancel()
		synctest.Wait()
		close(release)
		<-done
		if len(recorded) != 3 || len(started) != 3 || strings.Contains(logs.String(), "SECRET") || strings.Count(logs.String(), "completion unconfirmed") != 3 {
			t.Fatal("unsafe log, missing completion or repeated execution")
		}
	})
}

func TestPoolPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		var polls []int
		cfg := workerConfig()
		cfg.PollInterval = 3 * time.Second
		s := testStore{claim: func(context.Context, int) ([]postgres.ClaimedJob, error) {
			polls = append(polls, int(time.Since(start)/time.Second))
			switch len(polls) {
			case 3:
				return nil, nil
			case 5:
				cancel()
				return nil, nil
			}
			return nil, postgres.ErrUnavailable
		}}
		Run(ctx, s, nil, cfg, slog.New(slog.DiscardHandler))
		if !slices.Equal(polls, []int{0, 1, 3, 6, 7}) || backoff(20*time.Second) != 30*time.Second {
			t.Fatal("unexpected polling", polls)
		}
	})
}

func TestPoolShutdown(t *testing.T) {
	for _, scenario := range []string{"claim", "active", "persistence", "expired", "insufficient"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var calls, recorded int
				var outcome job.ExecutionResult
				cfg := workerConfig()
				cfg.WorkerConcurrency = 1
				s := testStore{claim: func(ctx context.Context, _ int) ([]postgres.ClaimedJob, error) {
					c := testClaim()
					switch scenario {
					case "claim":
						<-ctx.Done()
					case "expired":
						c.LeaseExpiresAt = time.Now().Add(-time.Second)
					case "insufficient":
						time.Sleep(29 * time.Second)
					}
					return []postgres.ClaimedJob{c}, nil
				}, complete: func(db context.Context, r job.ExecutionResult) error {
					recorded++
					outcome = r
					if db.Err() != nil {
						t.Error("completion started cancelled")
					}
					cancel()
					if scenario == "persistence" {
						<-db.Done()
						return db.Err()
					}
					return nil
				}}
				executor := execFunc(func(work context.Context, _ postgres.ClaimedJob) job.ExecutionResult {
					calls++
					if scenario == "active" {
						<-work.Done()
					}
					return job.ExecutionResult{HTTPStatus: 200}
				})
				done := make(chan struct{})
				start := time.Now()
				go func() { Run(ctx, s, executor, cfg, slog.New(slog.DiscardHandler)); close(done) }()
				synctest.Wait()
				if scenario == "active" || scenario == "claim" {
					cancel()
				}
				<-done
				if recorded != 1 {
					t.Fatal("lost claim")
				}
				switch scenario {
				case "claim":
					if calls != 0 || outcome.Failure != job.Interrupted {
						t.Fatal("started during shutdown")
					}
				case "active":
					if calls != 1 || outcome.Failure != job.Interrupted || time.Since(start) != 4*time.Second {
						t.Fatal("request not interrupted safely")
					}
				case "persistence":
					if calls != 1 || time.Since(start) != 5*time.Second {
						t.Fatal("unbounded cleanup")
					}
				default:
					if calls != 0 || outcome.Failure != job.LeaseBudget {
						t.Fatal("insufficient budget")
					}
				}
			})
		})
	}
}

func TestDeadline(t *testing.T) {
	c := testClaim()
	now := c.StartedAt
	c.LeaseExpiresAt = now.Add(30 * time.Second)
	if got := executionDeadline(c, now.Add(-5*time.Second), now, 30*time.Second).Sub(now); got != 23*time.Second {
		t.Fatal(got)
	}
	c.TimeoutMS = 150
	if got := executionDeadline(c, now, now, 30*time.Second).Sub(now); got != 150*time.Millisecond {
		t.Fatal(got)
	}
}
