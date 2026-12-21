package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

var (
	ErrNotFound = errors.New("job not found")
	ErrConflict = errors.New("duplicate job ID, idempotency key or occurrence")
	ErrInvalid  = errors.New("invalid job input")
	ErrDatabase = errors.New("database operation failed")
)

func classify(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "23505":
			return ErrConflict
		case "23503", "23514", "23502", "22P02", "22003", "22021", "22P05":
			return ErrInvalid
		}
	}
	return ErrDatabase
}

const (
	maxAttempts     = 100
	maxPayloadBytes = 1 << 20
)

type Jobs struct{ pool *pgxpool.Pool }

func NewJobs(pool *pgxpool.Pool) *Jobs { return &Jobs{pool} }

// CreateJob omits server-owned state. An empty ID requests a PostgreSQL UUID.
type CreateJob struct {
	ID string
	job.Task
	Status                     job.JobStatus
	ScheduledAt                *time.Time
	IdempotencyKey, ScheduleID *string
	OccurrenceAt               *time.Time
}

var uuidPattern = regexp.MustCompile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
var methodPattern = regexp.MustCompile("^[A-Z]+$")

func (in CreateJob) valid() bool {
	if in.MaxAttempts < 1 || in.MaxAttempts > maxAttempts || len(in.Payload) > maxPayloadBytes {
		return false
	}
	if in.ID != "" && !uuidPattern.MatchString(in.ID) {
		return false
	}
	if in.Status != job.Pending && in.Status != job.Scheduled {
		return false
	}
	if (in.Status == job.Scheduled && in.ScheduledAt == nil) || (in.ScheduledAt != nil && in.ScheduledAt.IsZero()) {
		return false
	}
	if (in.ScheduleID == nil) != (in.OccurrenceAt == nil) {
		return false
	}
	if in.ScheduleID != nil && (!uuidPattern.MatchString(*in.ScheduleID) || in.OccurrenceAt.IsZero()) {
		return false
	}
	if k := in.IdempotencyKey; k != nil && (strings.TrimSpace(*k) == "" || len(*k) > 256) {
		return false
	}
	if strings.TrimSpace(in.Name) == "" || !methodPattern.MatchString(in.Method) || !json.Valid(in.Payload) {
		return false
	}
	if in.InitialBackoffMS < 1 || in.MaxBackoffMS < in.InitialBackoffMS || in.MaxBackoffMS > 86400000 {
		return false
	}
	return in.TimeoutMS >= 1 && in.TimeoutMS <= 86400000 && validTarget(in.TargetURL)
}

func validTarget(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || strings.ContainsAny(raw, " #") || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if u.Port() != "" {
		p, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || p == 0 {
			return false
		}
	}
	return true
}

const columns = `id::text,name,target_url,method,payload,priority,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,
 status,scheduled_at,attempt_count,idempotency_key,schedule_id::text,occurrence_at,worker_id,claim_token::text,lease_expires_at,last_error,created_at,updated_at,completed_at`

func scanJob(row pgx.Row) (job.Job, error) {
	var j job.Job
	err := row.Scan(&j.ID, &j.Name, &j.TargetURL, &j.Method, &j.Payload, &j.Priority, &j.MaxAttempts, &j.InitialBackoffMS, &j.MaxBackoffMS, &j.TimeoutMS,
		&j.Status, &j.ScheduledAt, &j.AttemptCount, &j.IdempotencyKey, &j.ScheduleID, &j.OccurrenceAt,
		&j.WorkerID, &j.ClaimToken, &j.LeaseExpiresAt, &j.LastError, &j.CreatedAt, &j.UpdatedAt, &j.CompletedAt)
	if err != nil {
		return job.Job{}, classify(err)
	}
	return j, nil
}

func (r *Jobs) Create(ctx context.Context, in CreateJob) (job.Job, error) {
	if !in.valid() {
		return job.Job{}, ErrInvalid
	}
	return scanJob(r.pool.QueryRow(ctx, `INSERT INTO jobs
 (id,name,target_url,method,payload,priority,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,
 status,scheduled_at,idempotency_key,schedule_id,occurrence_at)
 VALUES(COALESCE(NULLIF($1,'')::uuid,gen_random_uuid()),$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,COALESCE($12,now()),$13,$14,$15)
 RETURNING `+columns, in.ID, in.Name, in.TargetURL, in.Method, in.Payload, in.Priority,
		in.MaxAttempts, in.InitialBackoffMS, in.MaxBackoffMS, in.TimeoutMS,
		in.Status, in.ScheduledAt, in.IdempotencyKey, in.ScheduleID, in.OccurrenceAt))
}

func (r *Jobs) Get(ctx context.Context, id string) (job.Job, error) {
	if !uuidPattern.MatchString(id) {
		return job.Job{}, ErrInvalid
	}
	return scanJob(r.pool.QueryRow(ctx, "SELECT "+columns+" FROM jobs WHERE id=$1", id))
}

type ListOptions struct {
	Status        job.JobStatus
	Limit, Offset int
}

func validPage(limit, offset int) bool {
	return limit >= 1 && limit <= 100 && offset >= 0 && offset <= 1_000_000
}

func (r *Jobs) List(ctx context.Context, o ListOptions) ([]job.Job, error) {
	if !validPage(o.Limit, o.Offset) || (o.Status != "" && !o.Status.Valid()) {
		return nil, ErrInvalid
	}
	sql := "SELECT " + columns + " FROM jobs"
	args := []any{o.Limit, o.Offset}
	if o.Status != "" {
		sql += " WHERE status=$3"
		args = append(args, o.Status)
	}
	rows, err := r.pool.Query(ctx, sql+" ORDER BY created_at DESC,id DESC LIMIT $1 OFFSET $2", args...)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	result := make([]job.Job, 0, o.Limit)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, j)
	}
	if rows.Err() != nil {
		return nil, classify(rows.Err())
	}
	return result, nil
}

type AttemptPage struct {
	Attempts []job.JobAttempt
	HasMore  bool
}

// Attempts reads one extra row to report whether another page is available.
func (r *Jobs) Attempts(ctx context.Context, id string, limit, offset int) (AttemptPage, error) {
	if !uuidPattern.MatchString(id) || !validPage(limit, offset) {
		return AttemptPage{}, ErrInvalid
	}
	rows, err := r.pool.Query(ctx, `SELECT id::text,job_id::text,attempt_number,worker_id,claim_token::text,status,
 started_at,completed_at,http_status,error_details,response_excerpt
 FROM job_attempts WHERE job_id=$1 ORDER BY attempt_number ASC LIMIT $2 OFFSET $3`, id, limit+1, offset)
	if err != nil {
		return AttemptPage{}, classify(err)
	}
	attempts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[job.JobAttempt])
	if err != nil {
		return AttemptPage{}, classify(err)
	}
	if len(attempts) == 0 {
		var exists bool
		if err = r.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", id).Scan(&exists); err != nil {
			return AttemptPage{}, classify(err)
		}
		if !exists {
			return AttemptPage{}, ErrNotFound
		}
	}
	return AttemptPage{Attempts: attempts[:min(limit, len(attempts))], HasMore: len(attempts) > limit}, nil
}
