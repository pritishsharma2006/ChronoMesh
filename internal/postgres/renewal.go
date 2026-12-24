package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

type LeaseRenewal struct {
	RenewedAt, LeaseExpiresAt time.Time
}

func validOwnership(c ClaimedJob) bool {
	return ValidID(c.JobID) && ValidID(c.AttemptID) && ValidID(c.ClaimToken) && job.ValidWorkerID(c.WorkerID) && c.AttemptNumber >= 1 && c.AttemptNumber <= 100
}

const renewSQL = `WITH stamp AS MATERIALIZED (SELECT clock_timestamp() AS ts)
 UPDATE jobs SET updated_at=stamp.ts,
 lease_expires_at=greatest(lease_expires_at,stamp.ts+$2::bigint*interval '1 millisecond')
 FROM stamp WHERE id=$1 AND lease_expires_at>stamp.ts
 RETURNING updated_at,lease_expires_at`

// RenewLease locks the same job and attempt as Complete. The second statement
// samples time after any lock wait. Only acknowledged commits grant more time.
func (r *Jobs) RenewLease(ctx context.Context, c ClaimedJob, lease time.Duration) (LeaseRenewal, error) {
	if !validOwnership(c) || !job.ValidLeaseDuration(lease) {
		return LeaseRenewal{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if ctx.Err() != nil {
		return LeaseRenewal{}, ctx.Err()
	}
	var result LeaseRenewal
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var locked int
		if err := tx.QueryRow(ctx, "SELECT 1"+lockOwnershipSQL, c.JobID, c.WorkerID, c.ClaimToken, c.AttemptNumber, c.AttemptID).Scan(&locked); err != nil {
			return err
		}
		return tx.QueryRow(ctx, renewSQL, c.JobID, lease.Milliseconds()).Scan(&result.RenewedAt, &result.LeaseExpiresAt)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return LeaseRenewal{}, ErrOwnershipLost
	}
	if err != nil {
		if ctx.Err() != nil {
			return LeaseRenewal{}, ctx.Err()
		}
		return LeaseRenewal{}, classify(err)
	}
	return result, nil
}
