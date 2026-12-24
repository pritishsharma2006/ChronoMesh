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

func TestHeartbeat(t *testing.T) {
	for _, scenario := range []string{"long", "timeout", "lost", "temporary", "ambiguous", "slow", "finish", "shutdown", "persistence"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := workerConfig()
				cfg.LeaseDuration = 3 * time.Second
				cfg.HeartbeatInterval = time.Second
				cfg.HeartbeatOperationTimeout = 300 * time.Millisecond
				cfg.WorkerConcurrency = 1
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				var renewals, requests, completions int
				var busy bool
				var elapsed time.Duration
				var outcome job.ExecutionResult
				start := time.Now()
				s := testStore{
					claim: func(context.Context, int) ([]postgres.ClaimedJob, error) {
						c := testClaim()
						// Database wall clock a day behind the worker.
						c.StartedAt = start.Add(-24 * time.Hour)
						c.LeaseExpiresAt = c.StartedAt.Add(cfg.LeaseDuration)
						c.TimeoutMS = 5500
						return []postgres.ClaimedJob{c}, nil
					},
					renew: func(op context.Context, c postgres.ClaimedJob, d time.Duration) (postgres.LeaseRenewal, error) {
						if busy || completions > 0 {
							t.Error("overlap")
						}
						busy = true
						defer func() { busy = false }()
						renewals++
						if remaining, ok := op.Deadline(); !ok || time.Until(remaining) > cfg.HeartbeatOperationTimeout {
							t.Error("unbounded operation")
						}
						stamp := time.Now().Add(24 * time.Hour)
						result := postgres.LeaseRenewal{RenewedAt: stamp, LeaseExpiresAt: stamp.Add(d)}
						switch scenario {
						case "lost":
							return result, postgres.ErrOwnershipLost
						case "temporary":
							if renewals == 1 {
								return result, postgres.ErrUnavailable
							}
						case "ambiguous":
							return result, postgres.ErrDatabase
						case "slow":
							time.Sleep(2 * time.Second)
						case "finish":
							<-op.Done()
							return result, op.Err()
						}
						return result, nil
					},
					complete: func(_ context.Context, r job.ExecutionResult) error {
						if busy {
							t.Error("renewal still running")
						}
						completions++
						outcome = r
						stop()
						if scenario == "persistence" {
							return postgres.ErrDatabase
						}
						return nil
					},
				}
				exec := execFunc(func(work context.Context, _ postgres.ClaimedJob) job.ExecutionResult {
					requests++
					duration := 4500 * time.Millisecond
					switch scenario {
					case "timeout":
						duration = 10 * time.Second
					case "finish":
						duration = 1100 * time.Millisecond
					case "shutdown":
						stop()
						duration = 3500 * time.Millisecond
					}
					select {
					case <-work.Done():
					case <-time.After(duration):
					}
					elapsed = time.Since(start)
					if scenario == "lost" || scenario == "ambiguous" || scenario == "slow" {
						stop()
					}
					return job.ExecutionResult{HTTPStatus: 200}
				})
				m := observability.New(nil)
				Run(observability.With(ctx, m), s, exec, cfg, slog.New(slog.DiscardHandler))
				value := testutil.ToFloat64
				if value(m.Active) != 0 || value(m.Claims) != 1 || value(m.Started) != 1 || value(m.Wakeups.WithLabelValues("poll")) != 1 {
					t.Fatal("worker accounting")
				}
				switch scenario {
				case "long", "shutdown":
					if value(m.Renewals.WithLabelValues("success")) != float64(renewals) || value(m.Completions.WithLabelValues("succeeded")) != 1 {
						t.Fatal("renewal or drain")
					}
				case "lost":
					if value(m.Losses.WithLabelValues("renewal")) != 1 || value(m.Renewals.WithLabelValues("ownership_lost")) != 1 {
						t.Fatal("missing lease loss")
					}
				case "temporary":
					if value(m.Renewals.WithLabelValues("unavailable")) != 1 {
						t.Fatal("renewal error")
					}
				case "persistence":
					if value(m.Unconfirmed) != 1 || value(m.Executions.WithLabelValues("success")) != 1 || value(m.Completions.WithLabelValues("succeeded")) != 0 {
						t.Fatal("ambiguous commit counted")
					}
				}
				if requests != 1 || renewals == 0 || busy {
					t.Fatal("invalid lifecycle")
				}
				switch scenario {
				case "lost":
					if completions != 0 || elapsed != time.Second {
						t.Fatal("stale result")
					}
				case "ambiguous", "slow":
					if completions != 0 || elapsed != 2400*time.Millisecond || renewals > 2 {
						t.Fatal("unsafe ownership extension", elapsed)
					}
				case "timeout":
					if elapsed != 5500*time.Millisecond || completions != 1 || outcome.Failure != job.Timeout {
						t.Fatal("absolute deadline")
					}
				default:
					if completions != 1 || outcome.Failure != "" || scenario != "finish" && renewals < 3 {
						t.Fatal("renewal or finalization", renewals, outcome.Failure)
					}
				}
			})
		})
	}
}
