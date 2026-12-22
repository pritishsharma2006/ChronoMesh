package postgres

import (
	"context"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

// ClaimedJob is for trusted workers only. ClaimToken authorizes future
// ownership-sensitive writes for this JobID and must stay out of logs and APIs.
type ClaimedJob struct {
	JobID string
	job.Task
	ScheduledAt, CreatedAt    time.Time
	AttemptID                 string
	AttemptNumber             int32
	WorkerID                  string
	ClaimToken                string `json:"-"`
	StartedAt, LeaseExpiresAt time.Time
}

func validClaim(workerID string, limit int, lease time.Duration) bool {
	return len(workerID) > 0 && len(workerID) <= 128 && utf8.ValidString(workerID) &&
		strings.TrimSpace(workerID) == workerID && strings.IndexFunc(workerID, unicode.IsControl) < 0 &&
		limit >= 1 && limit <= 100 && job.ValidLeaseDuration(lease)
}

const claimOrder = "priority DESC, scheduled_at, created_at, id"

const lockJobsSQL = `SELECT id FROM jobs
 WHERE status='pending' AND scheduled_at<=statement_timestamp()
 AND attempt_count<max_attempts
 AND worker_id IS NULL AND claim_token IS NULL AND lease_expires_at IS NULL
 ORDER BY ` + claimOrder + ` LIMIT $1 FOR UPDATE SKIP LOCKED`

// Claim commits the entire batch before exposing any ownership. Never retry
// here, since a broken connection during COMMIT can hide a successful commit.
func (r *Jobs) Claim(ctx context.Context, workerID string, limit int, leaseDuration time.Duration) ([]ClaimedJob, error) {
	if !validClaim(workerID, limit, leaseDuration) {
		return nil, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var claims []ClaimedJob
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, lockJobsSQL, limit)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[pgtype.UUID])
		if err != nil {
			return err
		}
		claims, err = claimLocked(ctx, tx, ids, workerID, leaseDuration)
		if err != nil {
			return err
		}
		return ctx.Err()
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, classify(err)
	}
	return claims, nil
}

// All selected rows remain locked. Sample the clock once after selection.
// RETURNING carries the persisted ownership into the matching attempt.
// Repeat the queue order because UPDATE and INSERT have no output order.
const claimLockedSQL = `WITH stamp AS MATERIALIZED (
 SELECT clock_timestamp() AS ts
), owned AS (
 UPDATE jobs j SET status='running', attempt_count=j.attempt_count+1,
 worker_id=$2, claim_token=gen_random_uuid(), updated_at=stamp.ts,
 lease_expires_at=stamp.ts + $3::bigint * interval '1 millisecond'
 FROM stamp WHERE j.id=ANY($1::uuid[]) AND j.status='pending' AND j.attempt_count<j.max_attempts
 RETURNING j.id,j.name,j.target_url,j.method,j.payload,j.priority,j.max_attempts,
 j.initial_backoff_ms,j.max_backoff_ms,j.timeout_ms,j.scheduled_at,j.created_at,
 j.attempt_count,j.worker_id,j.claim_token,j.updated_at,j.lease_expires_at
), attempts AS (
 INSERT INTO job_attempts (job_id,attempt_number,worker_id,claim_token,status,started_at)
 SELECT id,attempt_count,worker_id,claim_token,'running',updated_at FROM owned
 RETURNING id AS attempt_id,job_id,attempt_number,worker_id,claim_token,started_at,status
)
SELECT o.id::text AS result_id,o.name,o.target_url,o.method,o.payload,o.priority,o.max_attempts,
 o.initial_backoff_ms,o.max_backoff_ms,o.timeout_ms,o.scheduled_at,o.created_at,
 a.attempt_id::text,a.attempt_number,a.worker_id,a.claim_token::text,a.started_at,o.lease_expires_at
 FROM owned o JOIN attempts a ON a.job_id=o.id AND a.attempt_number=o.attempt_count
 AND a.worker_id=o.worker_id AND a.claim_token=o.claim_token
 AND a.started_at=o.updated_at AND a.status='running'
 ORDER BY ` + claimOrder

func claimLocked(ctx context.Context, tx pgx.Tx, ids []pgtype.UUID, workerID string, lease time.Duration) ([]ClaimedJob, error) {
	if len(ids) == 0 {
		return []ClaimedJob{}, nil
	}
	rows, err := tx.Query(ctx, claimLockedSQL, ids, workerID, lease.Milliseconds())
	if err != nil {
		return nil, err
	}
	claims, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ClaimedJob, error) {
		var c ClaimedJob
		err := row.Scan(&c.JobID, &c.Name, &c.TargetURL, &c.Method, &c.Payload, &c.Priority,
			&c.MaxAttempts, &c.InitialBackoffMS, &c.MaxBackoffMS, &c.TimeoutMS, &c.ScheduledAt,
			&c.CreatedAt, &c.AttemptID, &c.AttemptNumber, &c.WorkerID, &c.ClaimToken,
			&c.StartedAt, &c.LeaseExpiresAt)
		return c, err
	})
	if err != nil {
		return nil, err
	}
	// Even a trigger silently suppressing an insert must abort the batch.
	if len(claims) != len(ids) {
		return nil, ErrDatabase
	}
	return claims, nil
}
