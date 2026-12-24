package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

var ErrOwnershipLost = errors.New("job ownership lost")

// Lock both records before sampling the clock. A completion that waited for
// another transaction must not use the timestamp from before the wait.
const lockOwnershipSQL = ` FROM jobs j JOIN job_attempts a ON a.job_id=j.id
 WHERE j.id=$1 AND j.status='running' AND j.worker_id=$2 AND j.claim_token=$3
 AND j.attempt_count=$4 AND a.id=$5 AND a.status='running'
 AND a.worker_id=j.worker_id AND a.claim_token=j.claim_token AND a.attempt_number=j.attempt_count
 FOR UPDATE OF j,a`

const finishJobSQL = `WITH stamp AS MATERIALIZED (SELECT clock_timestamp() AS ts)
 UPDATE jobs SET status=$2, updated_at=stamp.ts,
 completed_at=CASE WHEN $2<>'retry_wait' THEN stamp.ts END,
 scheduled_at=CASE WHEN $2='retry_wait' THEN stamp.ts+$4::bigint*interval '1 millisecond' ELSE scheduled_at END,
 worker_id=NULL, claim_token=NULL, lease_expires_at=NULL, last_error=NULLIF($3,'')
 FROM stamp WHERE id=$1 AND lease_expires_at>stamp.ts RETURNING updated_at`

const finishAttemptSQL = `UPDATE job_attempts SET status=$2, completed_at=$3,
 http_status=NULLIF($4::int,0), response_excerpt=NULLIF($5,''), error_details=NULLIF($6,'')
 WHERE id=$1 AND status='running' AND job_id=$7 AND attempt_number=$8 AND worker_id=$9 AND claim_token=$10`

// Complete is single-use. A duplicate call loses ownership. A transport error
// at commit leaves the outcome uncertain and must never cause HTTP replay.
func (r *Jobs) Complete(ctx context.Context, c ClaimedJob, result job.ExecutionResult) error {
	_, err := r.CompleteWithDecision(ctx, c, result)
	return err
}

// CompleteWithDecision exposes retry details only after an acknowledged commit.
func (r *Jobs) CompleteWithDecision(ctx context.Context, c ClaimedJob, result job.ExecutionResult) (job.Completion, error) {
	var decision job.Completion
	if !validOwnership(c) || !result.Valid() {
		return decision, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if ctx.Err() != nil {
		return decision, ctx.Err()
	}
	attempt := job.AttemptSucceeded
	if result.Failure != "" {
		attempt = job.AttemptFailed
	}
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var policy job.RetryPolicy
		var count int32
		const lock = "SELECT j.attempt_count,j.max_attempts,j.initial_backoff_ms,j.max_backoff_ms" + lockOwnershipSQL
		row := tx.QueryRow(ctx, lock, c.JobID, c.WorkerID, c.ClaimToken, c.AttemptNumber, c.AttemptID)
		if err := row.Scan(&count, &policy.MaxAttempts, &policy.InitialBackoffMS, &policy.MaxBackoffMS); err != nil {
			return err
		}
		decision = policy.Decide(count, result)
		var completed time.Time
		if err := tx.QueryRow(ctx, finishJobSQL, c.JobID, decision.Status, string(result.Failure), decision.DelayMS).Scan(&completed); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, finishAttemptSQL, c.AttemptID, attempt, completed, result.HTTPStatus, result.Response, string(result.Failure), c.JobID, c.AttemptNumber, c.WorkerID, c.ClaimToken)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrDatabase
		}
		return ctx.Err()
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return job.Completion{}, ErrOwnershipLost
	}
	if err != nil {
		if ctx.Err() != nil {
			return job.Completion{}, ctx.Err()
		}
		return job.Completion{}, classify(err)
	}
	return decision, nil
}
