package postgres

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
)

type Submission struct {
	job.Task
	ScheduledAt    *time.Time
	IdempotencyKey *string
}

// Keep this field order stable. JSONB compares objects by value and numbers as
// exact PostgreSQL numerics. A missing requested time is always JSON null.
const identitySQL = `jsonb_build_array($1::text,$2::text,$3::text,$4::jsonb,$5::integer,
    $6::timestamptz AT TIME ZONE 'UTC',$7::integer,$8::bigint,$9::bigint,$10::bigint)`

// Submit returns the persisted job and whether this request created it.
func (r *Jobs) Submit(ctx context.Context, in Submission) (job.Job, bool, error) {
	if in.Task.Validate() != nil || !json.Valid(in.Payload) {
		return job.Job{}, false, ErrInvalid
	}
	if k := in.IdempotencyKey; k != nil && (len(*k) > 256 || strings.TrimSpace(*k) == "") {
		return job.Job{}, false, ErrInvalid
	}
	args := []any{in.Name, in.TargetURL, in.Method, in.Payload, in.Priority, in.ScheduledAt,
		in.MaxAttempts, in.InitialBackoffMS, in.MaxBackoffMS, in.TimeoutMS, in.IdempotencyKey}
	const insert = `INSERT INTO jobs
 (name,target_url,method,payload,priority,scheduled_at,max_attempts,initial_backoff_ms,
 max_backoff_ms,timeout_ms,idempotency_key,status,submission_identity)
 VALUES ($1,$2,$3,$4,$5,COALESCE($6::timestamptz,now()),$7,$8,$9,$10,$11,
 CASE WHEN $6::timestamptz > now() THEN 'scheduled' ELSE 'pending' END,
 CASE WHEN $11::text IS NOT NULL THEN ` + identitySQL + ` END)
 ON CONFLICT (idempotency_key) DO NOTHING RETURNING ` + columns
	j, err := scanJob(r.pool.QueryRow(ctx, insert, args...))
	if err != ErrNotFound {
		return j, err == nil, err
	}

	// A separate statement takes a fresh snapshot after waiting for the winning
	// insert. A SELECT in the same statement could miss a concurrent commit.
	const replay = `SELECT ` + columns + ` FROM jobs WHERE idempotency_key=$11 AND submission_identity=` + identitySQL
	j, err = scanJob(r.pool.QueryRow(ctx, replay, args...))
	if err == ErrNotFound {
		return job.Job{}, false, ErrIdempotency
	}
	return j, false, err
}

func (r *Jobs) Cancel(ctx context.Context, id string) (job.Job, error) {
	if !ValidID(id) {
		return job.Job{}, ErrInvalid
	}
	// The predicate is rechecked after a concurrent row lock is released.
	j, err := scanJob(r.pool.QueryRow(ctx, `UPDATE jobs SET status='cancelled',
 completed_at=now(),updated_at=now()
 WHERE id=$1 AND status IN ('pending','scheduled','retry_wait') RETURNING `+columns, id))
	if err != ErrNotFound {
		if m := observability.From(ctx); err == nil && m != nil {
			m.Cancellations.Inc()
		}
		return j, err
	}
	j, err = r.Get(ctx, id)
	if err == nil && j.Status != job.Cancelled {
		return job.Job{}, ErrConflict
	}
	return j, err
}

type Summary struct {
	ID, Name                            string
	Status                              job.JobStatus
	Priority, AttemptCount, MaxAttempts int32
	ScheduledAt, CreatedAt, UpdatedAt   time.Time
	CompletedAt                         *time.Time
	ReplayedFromJobID                   *string
}

const summarySQL = `SELECT id::text,name,status,priority,attempt_count,max_attempts,scheduled_at,
 created_at,updated_at,completed_at,replayed_from_job_id::text FROM jobs`

// Summaries keeps payloads, URLs and errors out of the page query.
func (r *Jobs) Summaries(ctx context.Context, o ListOptions) ([]Summary, bool, error) {
	if !ValidPage(o.Limit, o.Offset) || o.Status != "" && !o.Status.Valid() {
		return nil, false, ErrInvalid
	}
	sql := summarySQL
	args := []any{o.Limit + 1, o.Offset}
	if o.Status != "" {
		sql += " WHERE status=$3"
		args = append(args, o.Status)
	}
	return r.summaryPage(ctx, o.Limit, sql+" ORDER BY created_at DESC,id DESC LIMIT $1 OFFSET $2", args...)
}

func (r *Jobs) summaryPage(ctx context.Context, limit int, query string, args ...any) ([]Summary, bool, error) {
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, false, classify(err)
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Summary])
	if err != nil {
		return nil, false, classify(err)
	}
	return items[:min(len(items), limit)], len(items) > limit, nil
}
