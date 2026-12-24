// Package observability owns one isolated registry per executable.
package observability

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Metrics struct {
	initialized     atomic.Bool
	Registry        *prometheus.Registry
	HTTPRequests    *prometheus.CounterVec
	HTTPDuration    *prometheus.HistogramVec
	Inflight        prometheus.Gauge
	Submissions     *prometheus.CounterVec
	Cancellations   prometheus.Counter
	Replays         *prometheus.CounterVec
	Capacity        prometheus.Gauge
	Active          prometheus.Gauge
	Claims          prometheus.Counter
	Started         prometheus.Counter
	Executions      *prometheus.CounterVec
	Duration        prometheus.Histogram
	Completions     *prometheus.CounterVec
	Losses          *prometheus.CounterVec
	Unconfirmed     prometheus.Counter
	Retries         prometheus.Counter
	PromotedRetries prometheus.Counter
	Dead            *prometheus.CounterVec
	Delay           prometheus.Histogram
	Passes          *prometheus.CounterVec
	PhaseDuration   *prometheus.HistogramVec
	Promoted        prometheus.Counter
	Created         prometheus.Counter
	PhaseErrors     *prometheus.CounterVec
	Last            *prometheus.GaugeVec
	Renewals        *prometheus.CounterVec
	RenewDuration   prometheus.Histogram
	Recovered       *prometheus.CounterVec
	Abandoned       prometheus.Counter
	DBOperations    *prometheus.CounterVec
	DBDuration      *prometheus.HistogramVec
	Published       *prometheus.CounterVec
	Received        *prometheus.CounterVec
	Connected       prometheus.Gauge
	Reconnections   prometheus.Counter
	Wakeups         *prometheus.CounterVec
	Refresh         prometheus.Histogram
}

// Ready opens the readiness gate after role-specific startup has completed.
func Ready(ctx context.Context) {
	if m := From(ctx); m != nil {
		m.initialized.Store(true)
	}
}

// New uses a fresh registry even when multiple roles run in one test.
func New(pool *pgxpool.Pool) *Metrics {
	m := &Metrics{Registry: prometheus.NewRegistry()}
	buckets := []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 3600, 86400}
	m.HTTPRequests = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "http_requests_total", Help: "Public requests completed."}, []string{"method", "route", "class"})
	m.HTTPDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "chronomesh", Name: "http_request_duration_seconds", Help: "Public request duration including response writes.", Buckets: buckets}, []string{"method", "route"})
	m.Inflight = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "chronomesh", Name: "http_requests_in_flight", Help: "Public requests in progress."})
	m.Submissions = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_submissions_total", Help: "Submission decisions."}, []string{"outcome"})
	m.Cancellations = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_cancellations_total", Help: "Jobs newly cancelled."})
	m.Replays = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_replays_total", Help: "Replay decisions."}, []string{"outcome"})
	m.Capacity = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "chronomesh", Name: "worker_capacity", Help: "Configured execution slots."})
	m.Active = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "chronomesh", Name: "worker_active_jobs", Help: "Occupied slots including completion."})
	m.Claims = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "jobs_claimed_total", Help: "Confirmed claimed jobs."})
	m.Started = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_executions_started_total", Help: "HTTP executor invocations."})
	m.Executions = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_executions_total", Help: "HTTP executor results before persistence."}, []string{"outcome"})
	m.Duration = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: "chronomesh", Name: "job_execution_duration_seconds", Help: "HTTP executor duration.", Buckets: buckets})
	m.Completions = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_completions_total", Help: "Confirmed completion decisions."}, []string{"status"})
	m.Losses = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "worker_ownership_losses_total", Help: "Ownership lost or local safety cutoff."}, []string{"reason"})
	m.Unconfirmed = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "worker_completion_failures_total", Help: "Unconfirmed persistence excluding ownership loss."})
	m.Retries = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_retries_scheduled_total", Help: "Confirmed retry waits."})
	m.PromotedRetries = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_retries_promoted_total", Help: "Retry waits returned to pending."})
	m.Dead = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "jobs_dead_lettered_total", Help: "Confirmed transitions to dead letter."}, []string{"source"})
	m.Delay = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: "chronomesh", Name: "retry_delay_seconds", Help: "Persisted retry delay.", Buckets: buckets})
	m.Passes = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "scheduler_passes_total", Help: "Scheduler phase invocations completed."}, []string{"operation", "outcome"})
	m.PhaseDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "chronomesh", Name: "scheduler_operation_duration_seconds", Help: "Scheduler phase duration.", Buckets: buckets}, []string{"operation"})
	m.Promoted = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "scheduler_jobs_promoted_total", Help: "Scheduled jobs promoted."})
	m.Created = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "scheduler_occurrences_created_total", Help: "Committed recurring occurrences including partial batches."})
	m.PhaseErrors = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "scheduler_errors_total", Help: "Failed scheduler phases."}, []string{"operation"})
	m.Last = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: "chronomesh", Name: "scheduler_last_success_timestamp_seconds", Help: "Last successful phase end in Unix seconds."}, []string{"operation"})
	m.Renewals = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "lease_renewals_total", Help: "Lease renewal calls completed."}, []string{"outcome"})
	m.RenewDuration = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: "chronomesh", Name: "lease_renewal_duration_seconds", Help: "Lease renewal duration.", Buckets: buckets})
	m.Recovered = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "expired_jobs_recovered_total", Help: "Committed expired lease recovery by destination."}, []string{"status"})
	m.Abandoned = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "job_attempts_abandoned_total", Help: "Confirmed abandoned attempts."})
	m.DBOperations = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "db_operations_total", Help: "Repository calls completed."}, []string{"operation", "outcome"})
	m.DBDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "chronomesh", Name: "db_operation_duration_seconds", Help: "Repository call duration including pool wait.", Buckets: buckets}, []string{"operation"})
	m.Published = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "redis_notifications_published_total", Help: "Publication calls completed."}, []string{"outcome"})
	m.Received = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "redis_notifications_received_total", Help: "Subscription messages."}, []string{"outcome"})
	m.Connected = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "chronomesh", Name: "redis_subscription_connected", Help: "Acknowledged Redis subscription active."})
	m.Reconnections = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "chronomesh", Name: "redis_reconnections_total", Help: "Re-established subscriptions after first connection."})
	m.Wakeups = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "chronomesh", Name: "worker_wakeups_total", Help: "Claim scans by dispatcher trigger."}, []string{"trigger"})
	m.Refresh = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: "chronomesh", Name: "db_snapshot_refresh_duration_seconds", Help: "Snapshot refresh duration including failed attempts.", Buckets: buckets})

	m.Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.HTTPRequests,
		m.HTTPDuration,
		m.Inflight,
		m.Submissions,
		m.Cancellations,
		m.Replays,
		m.Capacity,
		m.Active,
		m.Claims,
		m.Started,
		m.Executions,
		m.Duration,
		m.Completions,
		m.Losses,
		m.Unconfirmed,
		m.Retries,
		m.PromotedRetries,
		m.Dead,
		m.Delay,
		m.Passes,
		m.PhaseDuration,
		m.Promoted,
		m.Created,
		m.PhaseErrors,
		m.Last,
		m.Renewals,
		m.RenewDuration,
		m.Recovered,
		m.Abandoned,
		m.DBOperations,
		m.DBDuration,
		m.Published,
		m.Received,
		m.Connected,
		m.Reconnections,
		m.Wakeups,
		m.Refresh)
	if pool != nil {
		m.poolStats(pool)
	}
	return m
}

// Carry the registry on operation contexts, including detached worker cleanup.
// An absent registry disables recording, including for existing library users.
type registryKey struct{}

func With(ctx context.Context, m *Metrics) context.Context {
	return context.WithValue(ctx, registryKey{}, m)
}

func From(ctx context.Context) *Metrics { m, _ := ctx.Value(registryKey{}).(*Metrics); return m }

func Outcome(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}

func (m *Metrics) DB(op string, start time.Time, err error) {
	if m == nil {
		return
	}
	m.DBDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	m.DBOperations.WithLabelValues(op, Outcome(err)).Inc()
}

func (m *Metrics) Phase(op string, start time.Time, err error) {
	if m == nil {
		return
	}
	m.DB(op, start, err)
	m.PhaseDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	m.Passes.WithLabelValues(op, Outcome(err)).Inc()
	if err != nil {
		m.PhaseErrors.WithLabelValues(op).Inc()
	} else {
		m.Last.WithLabelValues(op).SetToCurrentTime()
	}
}

func (m *Metrics) poolStats(pool *pgxpool.Pool) {
	gauge := func(name, help string, f func(*pgxpool.Stat) int32) {
		m.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "chronomesh", Subsystem: "db_pool", Name: name, Help: help}, func() float64 { return float64(f(pool.Stat())) }))
	}
	gauge("connections", "Acquired, idle and constructing connections.", (*pgxpool.Stat).TotalConns)
	gauge("acquired", "Checked out connections.", (*pgxpool.Stat).AcquiredConns)
	gauge("idle", "Currently idle connections.", (*pgxpool.Stat).IdleConns)
	gauge("max", "Configured connection limit.", (*pgxpool.Stat).MaxConns)
	counter := func(name, help string, f func(*pgxpool.Stat) float64) {
		m.Registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Namespace: "chronomesh", Subsystem: "db_pool", Name: name, Help: help}, func() float64 { return f(pool.Stat()) }))
	}
	counter("acquires_total", "Successful acquisitions.", func(s *pgxpool.Stat) float64 { return float64(s.AcquireCount()) })
	counter("waits_total", "Successful acquisitions that waited for an empty pool.", func(s *pgxpool.Stat) float64 { return float64(s.EmptyAcquireCount()) })
	counter("wait_seconds_total", "Time waiting during successful empty pool acquisitions.", func(s *pgxpool.Stat) float64 { return s.EmptyAcquireWaitTime().Seconds() })
	counter("cancelled_total", "Cancelled acquisitions.", func(s *pgxpool.Stat) float64 { return float64(s.CanceledAcquireCount()) })
}
