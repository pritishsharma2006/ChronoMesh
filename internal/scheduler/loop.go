package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
)

type Result struct {
	Created, Existing, Disabled int
	FirstDisabledID             string
}

type RecoveryResult struct {
	Recovered, Pending, DeadLetter, Abandoned int
}

var ErrInconsistent = errors.New("inconsistent expired ownership")

func recoveryFailure(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, ErrInconsistent):
		return "inconsistent"
	default:
		return "unconfirmed"
	}
}

type Store interface {
	RecoverExpiredJobs(context.Context, int) (RecoveryResult, error)
	PromoteDueRetries(context.Context, int) (int64, error)
	PromoteDue(context.Context, int) (int64, error)
	MaterializeDue(context.Context, int) (Result, error)
}

// Run starts immediately. Waiting after each pass prevents overlapping work
// and leaves a pause even if a slow database exceeds the polling interval.
func Run(ctx context.Context, store Store, cfg config.Config, log *slog.Logger) {
	RunWithPublisher(ctx, store, cfg, log, nil)
}

func RunWithPublisher(ctx context.Context, store Store, cfg config.Config, log *slog.Logger, publish func(context.Context)) {
	m := observability.From(ctx)
	delay := time.Duration(0)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		promote, stop := context.WithTimeout(ctx, cfg.SchedulerOperationTimeout)
		promoted, promoteErr := store.PromoteDue(promote, cfg.SchedulerBatchSize)
		stop()
		m.Phase("delayed", start, promoteErr)
		if m != nil && promoteErr == nil {
			m.Promoted.Add(float64(promoted))
		}
		if ctx.Err() != nil {
			return
		}
		retryStart := time.Now()
		retry, stop := context.WithTimeout(ctx, cfg.SchedulerOperationTimeout)
		retries, retryErr := store.PromoteDueRetries(retry, cfg.SchedulerBatchSize)
		stop()
		m.Phase("retry", retryStart, retryErr)
		if m != nil && retryErr == nil {
			m.PromotedRetries.Add(float64(retries))
		}
		retryDuration := time.Since(retryStart)
		if ctx.Err() != nil {
			return
		}

		recurringStart := time.Now()
		recurring, stop := context.WithTimeout(ctx, cfg.SchedulerOperationTimeout)
		result, recurringErr := store.MaterializeDue(recurring, cfg.SchedulerBatchSize)
		stop()
		m.Phase("recurring", recurringStart, recurringErr)
		if m != nil {
			m.Created.Add(float64(result.Created))
		}
		if ctx.Err() != nil {
			return
		}

		recoveryStart := time.Now()
		recovery, stop := context.WithTimeout(ctx, cfg.SchedulerOperationTimeout)
		counts, recoveryErr := store.RecoverExpiredJobs(recovery, cfg.RecoveryBatchSize)
		stop()
		m.Phase("recovery", recoveryStart, recoveryErr)
		if m != nil && recoveryErr == nil {
			m.Recovered.WithLabelValues("pending").Add(float64(counts.Pending))
			m.Recovered.WithLabelValues("dead_letter").Add(float64(counts.DeadLetter))
			m.Dead.WithLabelValues("recovery").Add(float64(counts.DeadLetter))
			m.Abandoned.Add(float64(counts.Abandoned))
		}
		recoveryDuration := time.Since(recoveryStart)
		if ctx.Err() != nil {
			return
		}

		// Created counts individually committed occurrences even when a
		// later occurrence failed. Each promotion and recovery commits a batch.
		available := (promoteErr == nil && promoted > 0) || (retryErr == nil && retries > 0) ||
			result.Created > 0 || (recoveryErr == nil && counts.Pending > 0)
		if publish != nil && available {
			publish(ctx)
		}

		level := slog.LevelDebug
		if retries > 0 || counts.Recovered > 0 || promoted > 0 || result.Created+result.Existing > 0 {
			level = slog.LevelInfo
		}
		if result.Disabled > 0 {
			level = slog.LevelWarn
		}
		if promoteErr != nil || retryErr != nil || recurringErr != nil || recoveryErr != nil {
			level = slog.LevelError
			delay = max(cfg.SchedulerPollInterval, min(30*time.Second, max(time.Second, 2*delay)))
		} else {
			delay = cfg.SchedulerPollInterval
		}
		log.Log(ctx, level, "scheduler pass", "promoted", promoted, "created", result.Created,
			"existing", result.Existing, "invalid_disabled", result.Disabled, "first_disabled_id", result.FirstDisabledID,
			"retries_promoted", retries, "retry_promotion_failed", retryErr != nil, "retry_promotion_duration", retryDuration,
			"promotion_failed", promoteErr != nil, "materialization_failed", recurringErr != nil,
			"recovered", counts.Recovered, "returned_pending", counts.Pending, "dead_letter", counts.DeadLetter,
			"abandoned", counts.Abandoned, "recovery_duration", recoveryDuration, "recovery_failure", recoveryFailure(recoveryErr),
			"duration", time.Since(start), "next_poll", delay)
		timer.Reset(delay)
	}
}
