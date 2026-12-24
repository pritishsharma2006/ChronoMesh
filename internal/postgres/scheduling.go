package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
)

const promoteSQL = `WITH due AS (
 SELECT id FROM jobs
 WHERE status='scheduled' AND scheduled_at<=now()
 ORDER BY scheduled_at,id LIMIT $1 FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j SET status='pending', updated_at=now()
FROM due WHERE j.id=due.id AND j.status='scheduled'`

func (r *Schedules) PromoteDue(ctx context.Context, limit int) (int64, error) {
	if limit < 1 || limit > 1000 {
		return 0, ErrInvalid
	}
	tag, err := r.pool.Exec(ctx, promoteSQL, limit)
	return tag.RowsAffected(), classify(err)
}

// Retry promotion has its own batch so delayed jobs cannot consume its limit.
const promoteRetriesSQL = `WITH due AS (
 SELECT id FROM jobs WHERE status='retry_wait' AND scheduled_at<=statement_timestamp()
 AND attempt_count<max_attempts AND worker_id IS NULL AND claim_token IS NULL AND lease_expires_at IS NULL
 ORDER BY scheduled_at,id LIMIT $1 FOR UPDATE SKIP LOCKED
)
UPDATE jobs j SET status='pending',updated_at=statement_timestamp()
FROM due WHERE j.id=due.id AND j.status='retry_wait'`

func (r *Schedules) PromoteDueRetries(ctx context.Context, limit int) (int64, error) {
	if limit < 1 || limit > 1000 {
		return 0, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	tag, err := r.pool.Exec(ctx, promoteRetriesSQL, limit)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, classify(err)
	}
	return tag.RowsAffected(), nil
}

const candidatesSQL = `SELECT id::text,next_run_at FROM recurring_schedules AS s
 WHERE enabled AND next_run_at<=now()
 ORDER BY next_run_at,s.id LIMIT $1 FOR UPDATE SKIP LOCKED`

type candidate struct {
	ID  string
	Due pgtype.Timestamptz
}

// The short selection statement skips busy rows and fixes the pass's work set.
// Its locks are released before processing. Each transaction must lock again
// and match the original cursor, even if another pass advanced it to a still-due time.
func (r *Schedules) MaterializeDue(ctx context.Context, limit int) (scheduler.Result, error) {
	var result scheduler.Result
	if limit < 1 || limit > 1000 {
		return result, ErrInvalid
	}
	rows, err := r.pool.Query(ctx, candidatesSQL, limit)
	if err != nil {
		return result, classify(err)
	}
	candidates, err := pgx.CollectRows(rows, pgx.RowToStructByPos[candidate])
	if err != nil {
		return result, classify(err)
	}
	var firstErr error
	for _, c := range candidates {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		var outcome occurrenceResult
		err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
			var err error
			outcome, err = materialize(ctx, tx, c)
			return err
		})
		if err != nil {
			failure := classify(err)
			if failure == ErrUnavailable || ctx.Err() != nil {
				return result, failure
			}
			if firstErr == nil {
				firstErr = failure
			}
			continue
		}
		switch outcome {
		case inserted:
			result.Created++
		case verified:
			result.Existing++
		case disabled:
			result.Disabled++
			if result.FirstDisabledID == "" {
				result.FirstDisabledID = c.ID
			}
		}
	}
	return result, firstErr
}

type occurrenceResult int

const (
	skipped occurrenceResult = iota
	inserted
	verified
	disabled
)

func materialize(ctx context.Context, tx pgx.Tx, c candidate) (occurrenceResult, error) {
	var task job.Task
	var expression string
	err := tx.QueryRow(ctx, `SELECT name,target_url,method,priority,max_attempts,initial_backoff_ms,
 max_backoff_ms,timeout_ms,cron_expression FROM recurring_schedules
 WHERE id=$1 AND enabled AND next_run_at=$2 AND next_run_at<=now()
 FOR UPDATE SKIP LOCKED`, c.ID, c.Due).Scan(&task.Name, &task.TargetURL, &task.Method, &task.Priority,
		&task.MaxAttempts, &task.InitialBackoffMS, &task.MaxBackoffMS, &task.TimeoutMS, &expression)
	if errors.Is(err, pgx.ErrNoRows) {
		return skipped, nil
	}
	if err != nil {
		return skipped, err
	}

	// JSONB validity and size are constrained by the schema. Copy the payload
	// inside PostgreSQL instead of bringing up to 1 MiB per row into Go.
	next, err := scheduler.Next(expression, c.Due.Time)
	if err != nil || c.Due.InfinityModifier != pgtype.Finite || task.Validate() != nil {
		return disableInvalid(ctx, tx, c.ID)
	}
	tag, err := tx.Exec(ctx, `INSERT INTO jobs
 (name,target_url,method,payload,priority,max_attempts,initial_backoff_ms,max_backoff_ms,
 timeout_ms,status,schedule_id,occurrence_at,scheduled_at)
 SELECT name,target_url,method,payload,priority,max_attempts,initial_backoff_ms,max_backoff_ms,
 timeout_ms,'pending',id,next_run_at,next_run_at FROM recurring_schedules WHERE id=$1
 ON CONFLICT (schedule_id,occurrence_at) DO NOTHING`, c.ID)
	if err != nil {
		return skipped, err
	}
	outcome := inserted
	if tag.RowsAffected() == 0 {
		// An earlier occurrence may already have changed lifecycle state. Compare
		// immutable task data and occurrence identity, never its current eligibility.
		var matches bool
		err = tx.QueryRow(ctx, `SELECT j.idempotency_key IS NULL AND
 (j.name,j.target_url,j.method,j.payload,j.priority,j.max_attempts,
 j.initial_backoff_ms,j.max_backoff_ms,j.timeout_ms) =
 (s.name,s.target_url,s.method,s.payload,s.priority,s.max_attempts,
 s.initial_backoff_ms,s.max_backoff_ms,s.timeout_ms)
 FROM jobs j JOIN recurring_schedules s ON j.schedule_id=s.id
 WHERE s.id=$1 AND j.occurrence_at=s.next_run_at`, c.ID).Scan(&matches)
		if errors.Is(err, pgx.ErrNoRows) {
			return skipped, ErrDatabase
		}
		if err != nil {
			return skipped, err
		}
		if !matches {
			return disableInvalid(ctx, tx, c.ID)
		}
		outcome = verified
	}
	if err := advance(ctx, tx, c, next); err != nil {
		return skipped, err
	}
	return outcome, nil
}

func advance(ctx context.Context, tx pgx.Tx, c candidate, next time.Time) error {
	tag, err := tx.Exec(ctx, `UPDATE recurring_schedules SET last_run_at=next_run_at,
 next_run_at=$3,updated_at=now() WHERE id=$1 AND enabled AND next_run_at=$2`, c.ID, c.Due, next)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrDatabase
	}
	return nil
}

// A permanently invalid definition must not monopolize even a one-row batch.
// Leave the original definition and occurrence time intact for inspection.
func disableInvalid(ctx context.Context, tx pgx.Tx, id string) (occurrenceResult, error) {
	tag, err := tx.Exec(ctx, "UPDATE recurring_schedules SET enabled=false,updated_at=now() WHERE id=$1", id)
	if err != nil {
		return skipped, err
	}
	if tag.RowsAffected() != 1 {
		return skipped, ErrDatabase
	}
	return disabled, nil
}
