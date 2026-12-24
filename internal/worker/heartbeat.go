package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

type renewal struct {
	start  time.Time
	result postgres.LeaseRenewal
	err    error
}

func renewalFailure(err error) string {
	switch {
	case errors.Is(err, postgres.ErrOwnershipLost):
		return "ownership_lost"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, postgres.ErrUnavailable):
		return "unavailable"
	case errors.Is(err, postgres.ErrDatabase):
		return "unconfirmed"
	default:
		return "internal"
	}
}

// executeOwned is the only writer of the local lease deadline. Keep its
// watchdog responsive even while a renewal is blocked acquiring a connection.
func executeOwned(work context.Context, store Store, executor Executor, c postgres.ClaimedJob, cfg config.Config, start, began, ownershipEnd time.Time, log *slog.Logger) (job.ExecutionResult, time.Time) {
	ctx, cancel := context.WithDeadline(work, began.Add(time.Duration(c.TimeoutMS)*time.Millisecond))
	defer cancel()
	reserve := config.CompletionReserve(cfg.LeaseDuration)
	safeUntil := ownershipEnd.Add(-reserve)
	expiry := time.NewTimer(time.Until(safeUntil))
	defer expiry.Stop()
	beat := time.NewTimer(time.Until(start.Add(cfg.HeartbeatInterval)))
	defer beat.Stop()
	finished := make(chan job.ExecutionResult, 1)
	m := observability.From(ctx)
	go func() {
		if m != nil {
			m.Started.Inc()
		}
		start := time.Now()
		result := executor.Execute(ctx, c)
		if m != nil {
			label := "success"
			if !result.Valid() {
				label = "invalid"
			} else if result.Failure != "" {
				label = string(result.Failure)
			}
			m.Duration.Observe(time.Since(start).Seconds())
			m.Executions.WithLabelValues(label).Inc()
		}
		finished <- result
	}()
	renewed := make(chan renewal, 1)
	pending := false
	failures := 0
	for {
		select {
		case <-beat.C:
			if ctx.Err() != nil || !time.Now().Before(safeUntil) {
				continue
			}
			pending = true
			opStart := time.Now()
			op, stop := context.WithDeadline(ctx, earlier(safeUntil, opStart.Add(cfg.HeartbeatOperationTimeout)))
			go func() {
				result, err := store.RenewLease(op, c, cfg.LeaseDuration)
				if err == nil {
					err = op.Err()
					if deadline, ok := op.Deadline(); err == nil && ok && !time.Now().Before(deadline) {
						err = context.DeadlineExceeded
					}
				}
				stop()
				m.DB("renew", opStart, err)
				if m != nil {
					outcome := "success"
					if err != nil {
						outcome = renewalFailure(err)
					}
					m.Renewals.WithLabelValues(outcome).Inc()
					m.RenewDuration.Observe(time.Since(opStart).Seconds())
				}
				renewed <- renewal{opStart, result, err}
			}()
		case r := <-renewed:
			pending = false
			now := time.Now()
			if !now.Before(safeUntil) {
				continue
			}
			if r.err != nil {
				category := renewalFailure(r.err)
				if failures == 0 || category == "ownership_lost" {
					log.Warn("heartbeat failed", "category", category)
				}
				failures++
				if category == "ownership_lost" || category == "internal" {
					cancel()
					<-finished
					if m != nil {
						m.Losses.WithLabelValues("renewal").Inc()
					}
					log.Warn("execution cancelled", "reason", category)
					return job.ExecutionResult{}, time.Time{}
				}
				// One retry, only with enough time for a full operation.
				delay := min(time.Second, max(50*time.Millisecond, cfg.HeartbeatInterval/4))
				if failures == 1 && now.Add(delay+cfg.HeartbeatOperationTimeout).Before(safeUntil) {
					beat.Reset(delay)
				}
				continue
			}
			duration := min(cfg.LeaseDuration, r.result.LeaseExpiresAt.Sub(r.result.RenewedAt))
			next := r.start.Add(duration - reserve)
			if !now.Before(next) {
				cancel()
				<-finished
				if m != nil {
					m.Losses.WithLabelValues("deadline").Inc()
				}
				log.Warn("execution cancelled", "reason", "late_renewal")
				return job.ExecutionResult{}, time.Time{}
			}
			failures = 0
			safeUntil = next
			expiry.Reset(time.Until(next))
			beat.Reset(time.Until(r.start.Add(cfg.HeartbeatInterval)))
			log.Debug("lease renewed", "duration", now.Sub(r.start))
		case <-expiry.C:
			cancel()
			<-finished
			if pending {
				<-renewed
			}
			if m != nil {
				m.Losses.WithLabelValues("deadline").Inc()
			}
			log.Warn("execution cancelled", "reason", "lease_budget_exhausted")
			return job.ExecutionResult{}, time.Time{}
		case result := <-finished:
			// Freeze the HTTP outcome before cancelling and joining any renewal.
			// Complete then performs the last ownership check under the same locks.
			if ctx.Err() != nil {
				result.Failure = requestFailure(ctx, ctx.Err())
			}
			cancel()
			if pending {
				r := <-renewed
				if errors.Is(r.err, postgres.ErrOwnershipLost) {
					if m != nil {
						m.Losses.WithLabelValues("renewal").Inc()
					}
					log.Warn("ownership lost before completion")
					return job.ExecutionResult{}, time.Time{}
				}
			}
			if !time.Now().Before(safeUntil) {
				if m != nil {
					m.Losses.WithLabelValues("deadline").Inc()
				}
				log.Warn("result withheld", "reason", "lease_budget_exhausted")
				return job.ExecutionResult{}, time.Time{}
			}
			return result, safeUntil.Add(reserve)
		}
	}
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
