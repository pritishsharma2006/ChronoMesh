// Package api exposes the versioned job management routes.
package api

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

type Store interface {
	DeadLetters(context.Context, int, int) ([]postgres.Summary, bool, error)
	DeadLetter(context.Context, string) (job.Job, error)
	Replay(context.Context, string, string) (job.Job, bool, error)
	Submit(context.Context, postgres.Submission) (job.Job, bool, error)
	Get(context.Context, string) (job.Job, error)
	Summaries(context.Context, postgres.ListOptions) ([]postgres.Summary, bool, error)
	Cancel(context.Context, string) (job.Job, error)
	Attempts(context.Context, string, int, int) (postgres.AttemptPage, error)
}

type ScheduleStore interface {
	Create(context.Context, job.Task, string) (job.RecurringSchedule, error)
	Get(context.Context, string) (job.RecurringSchedule, error)
	List(context.Context, postgres.ScheduleOptions) ([]postgres.ScheduleSummary, bool, error)
	Disable(context.Context, string) (job.RecurringSchedule, error)
}

type handler struct {
	publish   func(context.Context)
	schedules ScheduleStore
	store     Store
	timeout   time.Duration
	logger    *slog.Logger
}

type problem struct {
	status  int
	Code    string `json:"code"`
	Message string `json:"message"`
}

func invalid(message string) *problem { return &problem{400, "invalid_request", message} }

func failure(err error) *problem {
	switch {
	case errors.Is(err, postgres.ErrInvalid):
		return invalid("invalid job data or payload outside PostgreSQL limits")
	case errors.Is(err, postgres.ErrNotFound):
		return &problem{404, "not_found", "job not found"}
	case errors.Is(err, postgres.ErrConflict):
		return &problem{409, "conflict", "operation conflicts with existing job state"}
	case errors.Is(err, postgres.ErrIdempotency):
		return &problem{409, "idempotency_conflict", "key already used for a different or unverifiable submission"}
	case errors.Is(err, postgres.ErrUnavailable):
		return &problem{503, "database_unavailable", "database unavailable"}
	case errors.Is(err, context.DeadlineExceeded):
		return &problem{500, "internal_error", "operation timed out"}
	case errors.Is(err, context.Canceled):
		return &problem{500, "internal_error", "operation cancelled"}
	default:
		return &problem{500, "internal_error", "operation failed"}
	}
}

type endpoint func(http.ResponseWriter, *http.Request) (int, any)

func New(store Store, scheduleStore ScheduleStore, timeout time.Duration, logger *slog.Logger) http.Handler {
	return NewWithPublisher(store, scheduleStore, timeout, logger, nil)
}

func NewWithPublisher(store Store, scheduleStore ScheduleStore, timeout time.Duration, logger *slog.Logger, publish func(context.Context)) http.Handler {
	h := handler{publish: publish, store: store, schedules: scheduleStore, timeout: timeout, logger: logger}
	mux := http.NewServeMux()
	const jobs = "/api/v1/jobs"
	mux.HandleFunc("POST "+jobs, h.wrap(h.submit))
	mux.HandleFunc("GET "+jobs, h.wrap(h.list))
	mux.HandleFunc("GET "+jobs+"/{id}", h.wrap(h.get))
	mux.HandleFunc("POST "+jobs+"/{id}/cancel", h.wrap(h.cancel))
	mux.HandleFunc("GET "+jobs+"/{id}/attempts", h.wrap(h.attempts))
	const dead = "/api/v1/dead-letter/jobs"
	mux.HandleFunc("GET "+dead, h.wrap(h.deadLetters))
	mux.HandleFunc("GET "+dead+"/{id}", h.wrap(h.deadLetter))
	mux.HandleFunc("POST "+dead+"/{id}/replay", h.wrap(h.replay))
	const schedules = "/api/v1/schedules"
	mux.HandleFunc("POST "+schedules, h.wrap(h.createSchedule))
	mux.HandleFunc("GET "+schedules, h.wrap(h.listSchedules))
	mux.HandleFunc("GET "+schedules+"/{id}", h.wrap(h.getSchedule))
	mux.HandleFunc("POST "+schedules+"/{id}/disable", h.wrap(h.disableSchedule))
	for path, allow := range map[string]string{
		dead: "GET, HEAD", dead + "/{id}": "GET, HEAD", dead + "/{id}/replay": "POST",
		schedules: "GET, HEAD, POST", schedules + "/{id}": "GET, HEAD", schedules + "/{id}/disable": "POST",
		jobs: "GET, HEAD, POST", jobs + "/{id}": "GET, HEAD",
		jobs + "/{id}/cancel": "POST", jobs + "/{id}/attempts": "GET, HEAD",
	} {
		mux.HandleFunc(path, h.wrap(func(w http.ResponseWriter, _ *http.Request) (int, any) {
			w.Header().Set("Allow", allow)
			return reject(&problem{405, "method_not_allowed", "method not allowed"})
		}))
	}
	mux.HandleFunc("/", h.wrap(func(http.ResponseWriter, *http.Request) (int, any) {
		return reject(&problem{404, "not_found", "route not found"})
	}))
	return mux
}

func reject(p *problem) (int, any) {
	return p.status, struct {
		Error *problem `json:"error"`
	}{p}
}

func (h handler) wrap(next endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := rand.Text()
		w.Header().Set("X-Request-ID", id)
		w.Header().Set("Content-Type", "application/json")
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		status, body := next(w, r.WithContext(ctx))
		w.WriteHeader(status)
		err := json.NewEncoder(w).Encode(body)
		h.logger.Info("http request", "request_id", id, "method", r.Method, "route", r.Pattern,
			"status", status, "duration", time.Since(start), "write_failed", err != nil)
	}
}
