package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
)

type scheduleSummary struct {
	ID             string     `json:"id"`
	Name           string     `json:"name"`
	CronExpression string     `json:"cron_expression"`
	Enabled        bool       `json:"enabled"`
	Priority       int32      `json:"priority"`
	NextRunAt      time.Time  `json:"next_run_at"`
	LastRunAt      *time.Time `json:"last_run_at"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

type scheduleResponse struct {
	scheduleSummary
	TargetURL        string          `json:"target_url"`
	Method           string          `json:"method"`
	Payload          json.RawMessage `json:"payload"`
	MaxAttempts      int32           `json:"max_attempts"`
	InitialBackoffMS int64           `json:"initial_backoff_ms"`
	MaxBackoffMS     int64           `json:"max_backoff_ms"`
	TimeoutMS        int64           `json:"timeout_ms"`
}

type scheduleList struct {
	Schedules []scheduleSummary `json:"schedules"`
	pagination
}

func scheduleDetail(s job.RecurringSchedule) scheduleResponse {
	return scheduleResponse{
		scheduleSummary: scheduleSummary{ID: s.ID, Name: s.Name, CronExpression: s.CronExpression, Enabled: s.Enabled,
			Priority: s.Priority, NextRunAt: s.NextRunAt.UTC(), LastRunAt: utc(s.LastRunAt),
			CreatedAt: s.CreatedAt.UTC(), UpdatedAt: s.UpdatedAt.UTC()},
		TargetURL: s.TargetURL, Method: s.Method, Payload: s.Payload, MaxAttempts: s.MaxAttempts,
		InitialBackoffMS: s.InitialBackoffMS, MaxBackoffMS: s.MaxBackoffMS, TimeoutMS: s.TimeoutMS,
	}
}

func scheduleError(err error) (int, any) {
	switch {
	case errors.Is(err, postgres.ErrNotFound):
		return reject(&problem{404, "not_found", "schedule not found"})
	case errors.Is(err, scheduler.ErrCron):
		return reject(invalid(scheduler.ErrCron.Error()))
	case errors.Is(err, postgres.ErrInvalid):
		return reject(invalid("invalid schedule or payload outside PostgreSQL limits"))
	default:
		return reject(failure(err))
	}
}

func (h handler) createSchedule(w http.ResponseWriter, r *http.Request) (int, any) {
	if r.URL.RawQuery != "" {
		return reject(invalid("schedule creation does not accept query parameters"))
	}
	if len(r.Header.Values("Idempotency-Key")) > 0 {
		return reject(invalid("Idempotency-Key is unsupported for schedules"))
	}
	task, expression, p := readTask(w, r, h.timeout, true)
	if p != nil {
		return reject(p)
	}
	if expression == "" {
		return reject(invalid("cron_expression is required"))
	}
	start := time.Now()
	s, err := h.schedules.Create(r.Context(), task, expression)
	metrics := observability.From(r.Context())
	metrics.DB("schedule_create", start, err)
	if err != nil {
		return scheduleError(err)
	}
	w.Header().Set("Location", "/api/v1/schedules/"+s.ID)
	return http.StatusCreated, scheduleDetail(s)
}

func (h handler) listSchedules(_ http.ResponseWriter, r *http.Request) (int, any) {
	q, p := pageOptions(r, "enabled")
	if p != nil {
		return reject(p)
	}
	start := time.Now()
	schedules, more, err := h.schedules.List(r.Context(), postgres.ScheduleOptions{Enabled: q.Enabled, Limit: q.Limit, Offset: q.Offset})
	metrics := observability.From(r.Context())
	metrics.DB("schedule_list", start, err)
	if err != nil {
		return scheduleError(err)
	}
	out := scheduleList{Schedules: make([]scheduleSummary, len(schedules)), pagination: pagination{q.Limit, q.Offset, more}}
	for i, s := range schedules {
		out.Schedules[i] = scheduleSummary{ID: s.ID, Name: s.Name, CronExpression: s.CronExpression, Enabled: s.Enabled,
			Priority: s.Priority, NextRunAt: s.NextRunAt.UTC(), LastRunAt: utc(s.LastRunAt),
			CreatedAt: s.CreatedAt.UTC(), UpdatedAt: s.UpdatedAt.UTC()}
	}
	return http.StatusOK, out
}

func (h handler) getSchedule(_ http.ResponseWriter, r *http.Request) (int, any) {
	id := r.PathValue("id")
	if !postgres.ValidID(id) || r.URL.RawQuery != "" {
		return reject(invalid("expected a schedule UUID without query parameters"))
	}
	start := time.Now()
	s, err := h.schedules.Get(r.Context(), id)
	metrics := observability.From(r.Context())
	metrics.DB("schedule_get", start, err)
	if err != nil {
		return scheduleError(err)
	}
	return http.StatusOK, scheduleDetail(s)
}

func (h handler) disableSchedule(_ http.ResponseWriter, r *http.Request) (int, any) {
	id := r.PathValue("id")
	if !postgres.ValidID(id) || r.URL.RawQuery != "" {
		return reject(invalid("expected a schedule UUID without query parameters"))
	}
	if r.ContentLength != 0 {
		return reject(invalid("disable requires an empty body"))
	}
	start := time.Now()
	s, err := h.schedules.Disable(r.Context(), id)
	metrics := observability.From(r.Context())
	metrics.DB("schedule_disable", start, err)
	if err != nil {
		return scheduleError(err)
	}
	return http.StatusOK, scheduleDetail(s)
}
