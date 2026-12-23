package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
)

const expired = `j.status='running' AND j.lease_expires_at<=statement_timestamp()
 AND j.worker_id IS NOT NULL AND j.claim_token IS NOT NULL`

const currentAttempt = `a.job_id=j.id AND a.attempt_number=j.attempt_count
 AND a.status='running' AND a.worker_id=j.worker_id AND a.claim_token=j.claim_token
 AND NOT EXISTS (SELECT FROM job_attempts other WHERE other.job_id=j.id
 AND (other.attempt_number>j.attempt_count OR
 (other.attempt_number<j.attempt_count AND other.status='running')))`

const lockExpiredSQL = `SELECT j.id FROM jobs j JOIN job_attempts a ON ` + currentAttempt + `
 WHERE ` + expired + `
 ORDER BY j.lease_expires_at,j.id LIMIT $1 FOR UPDATE OF j,a SKIP LOCKED`

// Check for malformed ownership when the valid queue drains. An inconsistent
// row must neither consume the batch limit nor block progress on healthy rows.
const inconsistentSQL = `SELECT EXISTS(SELECT FROM jobs j WHERE ` + expired + `
 AND NOT EXISTS(SELECT FROM job_attempts a WHERE ` + currentAttempt + `))`

// Both rows are already locked. Recheck expiry with a fresh database clock,
// then feed only the attempts actually abandoned into the job update.
const recoverLockedSQL = `WITH stamp AS MATERIALIZED (SELECT clock_timestamp() AS ts),
 abandoned AS (
 UPDATE job_attempts a SET status='abandoned',completed_at=stamp.ts,error_details='lease_expired'
 FROM jobs j,stamp WHERE j.id=ANY($1::uuid[]) AND j.status='running'
 AND j.lease_expires_at<=stamp.ts AND ` + currentAttempt + `
 RETURNING a.job_id,a.completed_at
 ), recovered AS (
 UPDATE jobs j SET status=CASE WHEN attempt_count<max_attempts THEN 'pending' ELSE 'dead_letter' END,
 completed_at=CASE WHEN attempt_count>=max_attempts THEN a.completed_at END,
 updated_at=a.completed_at,last_error='lease_expired',worker_id=NULL,claim_token=NULL,lease_expires_at=NULL
 FROM abandoned a WHERE j.id=a.job_id
 RETURNING j.status
 )
 SELECT count(*),count(*) FILTER (WHERE status='pending'),
 count(*) FILTER (WHERE status='dead_letter'),(SELECT count(*) FROM abandoned) FROM recovered`

func (r *Schedules) RecoverExpiredJobs(ctx context.Context, limit int) (scheduler.RecoveryResult, error) {
	var result scheduler.RecoveryResult
	if limit < 1 || limit > 1000 {
		return result, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return result, err
	}
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, lockExpiredSQL, limit)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[pgtype.UUID])
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			var inconsistent bool
			if err := tx.QueryRow(ctx, inconsistentSQL).Scan(&inconsistent); err != nil {
				return err
			}
			if inconsistent {
				return scheduler.ErrInconsistent
			}
			return nil
		}
		if err := tx.QueryRow(ctx, recoverLockedSQL, ids).Scan(&result.Recovered, &result.Pending, &result.DeadLetter, &result.Abandoned); err != nil {
			return err
		}
		if result.Recovered != len(ids) || result.Abandoned != len(ids) || result.Pending+result.DeadLetter != len(ids) {
			return scheduler.ErrInconsistent
		}
		return ctx.Err()
	})
	if err == nil {
		return result, nil
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	} else if !errors.Is(err, scheduler.ErrInconsistent) {
		err = classify(err)
	}
	return scheduler.RecoveryResult{}, err
}
