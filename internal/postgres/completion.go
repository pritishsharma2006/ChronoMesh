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
const lockOwnershipSQL = `SELECT 1 FROM jobs j JOIN job_attempts a ON a.job_id=j.id
 WHERE j.id=$1 AND j.status='running' AND j.worker_id=$2 AND j.claim_token=$3
 AND j.attempt_count=$4 AND a.id=$5 AND a.status='running'
 AND a.worker_id=j.worker_id AND a.claim_token=j.claim_token AND a.attempt_number=j.attempt_count
 FOR UPDATE OF j,a`

const finishJobSQL = `WITH stamp AS MATERIALIZED (SELECT clock_timestamp() AS ts)
 UPDATE jobs SET status=$2, completed_at=stamp.ts, updated_at=stamp.ts,
 worker_id=NULL, claim_token=NULL, lease_expires_at=NULL, last_error=NULLIF($3,'')
 FROM stamp WHERE id=$1 AND lease_expires_at>stamp.ts RETURNING completed_at`

const finishAttemptSQL = `UPDATE job_attempts SET status=$2, completed_at=$3,
 http_status=NULLIF($4::int,0), response_excerpt=NULLIF($5,''), error_details=NULLIF($6,'')
 WHERE id=$1 AND status='running' AND job_id=$7 AND attempt_number=$8 AND worker_id=$9 AND claim_token=$10`

// Complete is single-use. A duplicate call loses ownership. A transport error
// at commit leaves the outcome uncertain and must never cause HTTP replay.
func (r *Jobs) Complete(ctx context.Context, c ClaimedJob, result job.ExecutionResult) error {
	if !ValidID(c.JobID) || !ValidID(c.AttemptID) || !ValidID(c.ClaimToken) || !job.ValidWorkerID(c.WorkerID) ||
		c.AttemptNumber < 1 || c.AttemptNumber > 100 || !result.Valid() {
		return ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	status, attempt := job.Succeeded, job.AttemptSucceeded
	if result.Failure != "" {
		status, attempt = job.DeadLetter, job.AttemptFailed
	}
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var locked int
		if err := tx.QueryRow(ctx, lockOwnershipSQL, c.JobID, c.WorkerID, c.ClaimToken, c.AttemptNumber, c.AttemptID).Scan(&locked); err != nil {
			return err
		}
		var completed time.Time
		if err := tx.QueryRow(ctx, finishJobSQL, c.JobID, status, string(result.Failure)).Scan(&completed); err != nil {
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
		return ErrOwnershipLost
	}
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return classify(err)
}
