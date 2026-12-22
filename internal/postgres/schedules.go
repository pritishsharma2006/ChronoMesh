package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
)

type Schedules struct{ pool *pgxpool.Pool }

func NewSchedules(pool *pgxpool.Pool) *Schedules { return &Schedules{pool} }

const scheduleColumns = `id::text,name,target_url,method,payload,priority,max_attempts,
 initial_backoff_ms,max_backoff_ms,timeout_ms,cron_expression,enabled,next_run_at,
 last_run_at,created_at,updated_at`

func scanSchedule(row pgx.Row) (job.RecurringSchedule, error) {
	var s job.RecurringSchedule
	err := row.Scan(&s.ID, &s.Name, &s.TargetURL, &s.Method, &s.Payload, &s.Priority, &s.MaxAttempts,
		&s.InitialBackoffMS, &s.MaxBackoffMS, &s.TimeoutMS, &s.CronExpression, &s.Enabled, &s.NextRunAt,
		&s.LastRunAt, &s.CreatedAt, &s.UpdatedAt)
	if err != nil {
		return job.RecurringSchedule{}, err
	}
	return s, nil
}

func (r *Schedules) Create(ctx context.Context, task job.Task, expression string) (job.RecurringSchedule, error) {
	if task.Validate() != nil || !json.Valid(task.Payload) {
		return job.RecurringSchedule{}, ErrInvalid
	}
	var saved job.RecurringSchedule
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		// The column defaults use the same transaction timestamp.
		var reference time.Time
		if err := tx.QueryRow(ctx, "SELECT now()").Scan(&reference); err != nil {
			return err
		}
		next, err := scheduler.Next(expression, reference)
		if err != nil {
			return err
		}
		saved, err = scanSchedule(tx.QueryRow(ctx, `INSERT INTO recurring_schedules
 (name,target_url,method,payload,priority,max_attempts,initial_backoff_ms,max_backoff_ms,
 timeout_ms,cron_expression,next_run_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING `+scheduleColumns,
			task.Name, task.TargetURL, task.Method, task.Payload, task.Priority, task.MaxAttempts,
			task.InitialBackoffMS, task.MaxBackoffMS, task.TimeoutMS, expression, next))
		return err
	})
	if errors.Is(err, scheduler.ErrCron) {
		return job.RecurringSchedule{}, scheduler.ErrCron
	}
	if err != nil {
		return job.RecurringSchedule{}, classify(err)
	}
	return saved, nil
}

func (r *Schedules) Get(ctx context.Context, id string) (job.RecurringSchedule, error) {
	if !ValidID(id) {
		return job.RecurringSchedule{}, ErrInvalid
	}
	s, err := scanSchedule(r.pool.QueryRow(ctx, "SELECT "+scheduleColumns+" FROM recurring_schedules WHERE id=$1", id))
	return s, classify(err)
}

func (r *Schedules) Disable(ctx context.Context, id string) (job.RecurringSchedule, error) {
	if !ValidID(id) {
		return job.RecurringSchedule{}, ErrInvalid
	}
	s, err := scanSchedule(r.pool.QueryRow(ctx, `UPDATE recurring_schedules
 SET enabled=false,updated_at=clock_timestamp() WHERE id=$1 AND enabled RETURNING `+scheduleColumns, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return r.Get(ctx, id)
	}
	return s, classify(err)
}

type ScheduleSummary struct {
	ID, Name, CronExpression string
	Enabled                  bool
	Priority                 int32
	NextRunAt                time.Time
	LastRunAt                *time.Time
	CreatedAt, UpdatedAt     time.Time
}

type ScheduleOptions struct {
	Limit, Offset int
	Enabled       *bool
}

func (r *Schedules) List(ctx context.Context, o ScheduleOptions) ([]ScheduleSummary, bool, error) {
	if !ValidPage(o.Limit, o.Offset) {
		return nil, false, ErrInvalid
	}
	sql := `SELECT id::text,name,cron_expression,enabled,priority,next_run_at,last_run_at,
 created_at,updated_at FROM recurring_schedules AS s`
	args := []any{o.Limit + 1, o.Offset}
	if o.Enabled != nil {
		sql += " WHERE enabled=$3"
		args = append(args, *o.Enabled)
	}
	rows, err := r.pool.Query(ctx, sql+" ORDER BY created_at DESC,s.id DESC LIMIT $1 OFFSET $2", args...)
	if err != nil {
		return nil, false, classify(err)
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ScheduleSummary])
	if err != nil {
		return nil, false, classify(err)
	}
	return items[:min(len(items), o.Limit)], len(items) > o.Limit, nil
}
