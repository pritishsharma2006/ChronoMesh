// Package worker coordinates bounded HTTP execution and durable completion.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

type Store interface {
	RenewLease(context.Context, postgres.ClaimedJob, time.Duration) (postgres.LeaseRenewal, error)
	Claim(context.Context, string, int, time.Duration) ([]postgres.ClaimedJob, error)
	CompleteWithDecision(context.Context, postgres.ClaimedJob, job.ExecutionResult) (job.Completion, error)
}

type Executor interface {
	Execute(context.Context, postgres.ClaimedJob) job.ExecutionResult
}

func backoff(previous time.Duration) time.Duration {
	return min(30*time.Second, max(time.Second, previous*2))
}

// Run has a single dispatcher. A slot stays occupied until persistence ends.
// Polling, in-flight HTTP and completion have separate cancellation lifetimes.
func Run(ctx context.Context, store Store, executor Executor, cfg config.Config, logger *slog.Logger) {
	RunWithWakeups(ctx, store, executor, cfg, logger, nil)
}

// RunWithWakeups serializes all claim triggers through the same timer.
// A nil receive channel disables hints, including during database backoff.
func RunWithWakeups(ctx context.Context, store Store, executor Executor, cfg config.Config, logger *slog.Logger, wake <-chan struct{}) {
	logger = logger.With("worker_id", cfg.WorkerID)
	cleanup, stopCleanup := context.WithCancel(context.WithoutCancel(ctx))
	defer stopCleanup()
	work, stopWork := context.WithCancel(cleanup)
	defer stopWork()
	finished := make(chan struct{}, cfg.WorkerConcurrency)
	active := 0
	timer := time.NewTimer(0)
	defer timer.Stop()
	var delay time.Duration
	var listen <-chan struct{}
	var nextPoll, nextHint time.Time
	var notified bool
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case _, ok := <-listen:
			listen = nil
			if !ok {
				wake = nil
				continue
			}
			// The first hint wakes immediately. After an empty hint scan, pace
			// subsequent hints without pushing the fallback deadline back.
			notified = true
			timer.Reset(min(time.Until(nextPoll), max(0, time.Until(nextHint))))
		case <-finished:
			if active == cfg.WorkerConcurrency {
				timer.Reset(0)
			}
			active--
		case <-timer.C:
			if ctx.Err() != nil {
				break
			}
			listen = nil
			// A scan covers any pending hint, including one received while full.
			select {
			case <-wake:
			default:
			}
			free := cfg.WorkerConcurrency - active
			start := time.Now()
			claims, err := store.Claim(ctx, cfg.WorkerID, min(100, free), cfg.LeaseDuration)
			if err != nil {
				notified = false
				delay = backoff(delay)
				logger.Warn("claim failed", "next_poll", delay, "outcome", "unconfirmed")
				timer.Reset(delay)
				continue
			}
			delay = 0
			now := time.Now()
			if !notified || !now.Before(nextPoll) {
				nextPoll = now.Add(cfg.PollInterval)
			}
			if notified && len(claims) == 0 {
				nextHint = now.Add(100 * time.Millisecond)
			}
			notified = false
			for _, claim := range claims {
				active++
				go func() {
					defer func() { finished <- struct{}{} }()
					process(ctx, work, cleanup, store, executor, claim, start, cfg, logger)
				}()
			}
			if active < cfg.WorkerConcurrency {
				listen = wake
				timer.Reset(time.Until(nextPoll))
			}
		}
	}
	// Keep the final fifth (up to two seconds) for recording interruptions.
	reserve := min(2*time.Second, cfg.ShutdownTimeout/5)
	cancelHTTP := time.AfterFunc(cfg.ShutdownTimeout-reserve, stopWork)
	cancelDB := time.AfterFunc(cfg.ShutdownTimeout, stopCleanup)
	defer cancelHTTP.Stop()
	defer cancelDB.Stop()
	for range active {
		<-finished
	}
}

// The monotonic bound charges the entire claim round trip against the lease.
// Only differences between timestamps from the same clock are meaningful.
func initialOwnershipEnd(c postgres.ClaimedJob, start time.Time, lease time.Duration) time.Time {
	return start.Add(min(lease, c.LeaseExpiresAt.Sub(c.StartedAt)))
}

func executionDeadline(c postgres.ClaimedJob, ownershipEnd, now time.Time, lease time.Duration) time.Time {
	return earlier(ownershipEnd.Add(-config.CompletionReserve(lease)), now.Add(time.Duration(c.TimeoutMS)*time.Millisecond))
}

func process(poll, work, cleanup context.Context, store Store, executor Executor, c postgres.ClaimedJob, start time.Time, cfg config.Config, log *slog.Logger) {
	began := time.Now()
	ownershipEnd := initialOwnershipEnd(c, start, cfg.LeaseDuration)
	deadline := executionDeadline(c, ownershipEnd, began, cfg.LeaseDuration)
	log = log.With("job_id", c.JobID, "attempt", c.AttemptNumber)
	var result job.ExecutionResult
	switch {
	case poll.Err() != nil:
		// A commit raced shutdown. Finalize this unstarted claim without sending it.
		result.Failure = job.Interrupted
	case !deadline.After(began):
		result.Failure = job.LeaseBudget
	default:
		result, ownershipEnd = executeOwned(work, store, executor, c, cfg, start, began, ownershipEnd, log)
		if ownershipEnd.IsZero() {
			return
		}
	}
	duration := time.Since(began)
	log = log.With("duration", duration)
	if result.HTTPStatus != 0 {
		log = log.With("http_status", result.HTTPStatus)
	}
	if !result.Valid() {
		log.Error("invalid execution result")
		return
	}
	outcome := "succeeded"
	if result.Failure != "" {
		outcome = "failed"
		log = log.With("failure", result.Failure)
	}
	log = log.With("outcome", outcome)
	// Never replay HTTP on a persistence error, even if COMMIT was ambiguous.
	now := time.Now()
	if !now.Before(ownershipEnd) {
		log.Warn("result withheld", "reason", "ownership_deadline_elapsed")
		return
	}
	limit := earlier(now.Add(10*time.Second), ownershipEnd)
	ctx, cancel := context.WithDeadline(cleanup, limit)
	defer cancel()
	persist := time.Now()
	decision, err := store.CompleteWithDecision(ctx, c, result)
	log = log.With("completion_duration", time.Since(persist))
	switch {
	case errors.Is(err, postgres.ErrOwnershipLost):
		log.Warn("ownership lost")
	case err != nil:
		log.Error("completion unconfirmed")
	default:
		log.Info("execution recorded", "job_status", decision.Status, "retry_delay_ms", decision.DelayMS, "remaining_attempts", decision.Remaining)
	}
}
