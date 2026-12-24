package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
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
		if ctx.Err() != nil {
			return
		}
		retryStart := time.Now()
		retry, stop := context.WithTimeout(ctx, cfg.SchedulerOperationTimeout)
		retries, retryErr := store.PromoteDueRetries(retry, cfg.SchedulerBatchSize)
		stop()
		retryDuration := time.Since(retryStart)
		if ctx.Err() != nil {
			return
		}

		recurring, stop := context.WithTimeout(ctx, cfg.SchedulerOperationTimeout)
		result, recurringErr := store.MaterializeDue(recurring, cfg.SchedulerBatchSize)
		stop()
		if ctx.Err() != nil {
			return
		}

		recoveryStart := time.Now()
		recovery, stop := context.WithTimeout(ctx, cfg.SchedulerOperationTimeout)
		counts, recoveryErr := store.RecoverExpiredJobs(recovery, cfg.RecoveryBatchSize)
		stop()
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
