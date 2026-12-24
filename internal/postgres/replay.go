package postgres

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

const deadLettersSQL = summarySQL + ` WHERE status='dead_letter'
 ORDER BY completed_at DESC,jobs.id DESC LIMIT $1 OFFSET $2`

func (r *Jobs) DeadLetters(ctx context.Context, limit, offset int) ([]Summary, bool, error) {
	if !ValidPage(limit, offset) {
		return nil, false, ErrInvalid
	}
	return r.summaryPage(ctx, limit, deadLettersSQL, limit+1, offset)
}

func (r *Jobs) DeadLetter(ctx context.Context, id string) (job.Job, error) {
	if !ValidID(id) {
		return job.Job{}, ErrInvalid
	}
	return scanJob(r.pool.QueryRow(ctx, "SELECT "+columns+" FROM jobs WHERE id=$1 AND status='dead_letter'", id))
}

const copyReplaySQL = `INSERT INTO jobs
 (id,replayed_from_job_id,status,name,target_url,method,payload,priority,timeout_ms,
 max_attempts,initial_backoff_ms,max_backoff_ms)
 SELECT $2,id,'pending',name,target_url,method,payload,priority,timeout_ms,
 max_attempts,initial_backoff_ms,max_backoff_ms FROM jobs WHERE id=$1 AND status='dead_letter'
 RETURNING ` + columns

// Replay reserves a UUID only for the winning key. The deferred foreign key
// requires its job to exist by commit. Nothing is published from this transaction.
func (r *Jobs) Replay(ctx context.Context, source, key string) (job.Job, bool, error) {
	if !ValidID(source) || !job.ValidIdempotencyKey(key) {
		return job.Job{}, false, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if ctx.Err() != nil {
		return job.Job{}, false, ctx.Err()
	}
	var child job.Job
	var created bool
	err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var status job.JobStatus
		if err := tx.QueryRow(ctx, "SELECT status FROM jobs WHERE id=$1 FOR SHARE", source).Scan(&status); err != nil {
			return classify(err)
		}
		if status != job.DeadLetter {
			return ErrConflict
		}

		var id string
		err := tx.QueryRow(ctx, `INSERT INTO replay_requests(replay_key) VALUES($1)
 ON CONFLICT (replay_key) DO NOTHING RETURNING replay_job_id::text`, key).Scan(&id)
		switch {
		case err == nil:
			created = true
			child, err = scanJob(tx.QueryRow(ctx, copyReplaySQL, source, id))
		case errors.Is(err, pgx.ErrNoRows):
			// The unique check may have waited for a winner invisible to the
			// INSERT snapshot. READ COMMITTED provides a new snapshot here.
			child, err = scanJob(tx.QueryRow(ctx, "SELECT "+columns+` FROM jobs WHERE id=
 (SELECT replay_job_id FROM replay_requests WHERE replay_key=$1)`, key))
		default:
			return classify(err)
		}
		if errors.Is(err, ErrNotFound) {
			return ErrDatabase
		}
		if err != nil {
			return err
		}
		if child.ReplayedFromJobID == nil {
			return ErrDatabase
		}
		if !strings.EqualFold(*child.ReplayedFromJobID, source) {
			return ErrIdempotency
		}
		return ctx.Err()
	})
	if err != nil {
		if ctx.Err() != nil {
			return job.Job{}, false, ctx.Err()
		}
		switch err {
		case ErrConflict, ErrNotFound, ErrIdempotency, ErrUnavailable, ErrDatabase, ErrInvalid:
			return job.Job{}, false, err
		default:
			return job.Job{}, false, classify(err)
		}
	}
	return child, created, nil
}
