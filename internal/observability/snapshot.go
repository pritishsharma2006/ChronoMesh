package observability

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// One consistent statement. The jobs ownership constraint guarantees that
// pending jobs have no worker, token or lease.
const snapshotSQL = `WITH queue AS (
 SELECT status,lease_expires_at,CASE WHEN status='pending' AND attempt_count<max_attempts AND scheduled_at<=statement_timestamp() THEN scheduled_at END AS eligible
 FROM jobs)
SELECT count(*) FILTER (WHERE status='scheduled'),count(*) FILTER (WHERE status='pending'),
 count(*) FILTER (WHERE status='running'),count(*) FILTER (WHERE status='retry_wait'),
 count(*) FILTER (WHERE status='succeeded'),count(*) FILTER (WHERE status='dead_letter'),
 count(*) FILTER (WHERE status='cancelled'),count(eligible),
 coalesce(extract(epoch FROM statement_timestamp()-min(eligible)),0)::float8,
 count(*) FILTER (WHERE status='running' AND lease_expires_at<=statement_timestamp())
 FROM queue`

type sample struct {
	counts            [7]int64
	eligible, expired int64
	age               float64
	last              time.Time
	success           float64
}

func readSnapshot(ctx context.Context, pool *pgxpool.Pool) (sample, error) {
	var s sample
	c := &s.counts
	err := pool.QueryRow(ctx, snapshotSQL).Scan(&c[0], &c[1], &c[2], &c[3], &c[4], &c[5], &c[6], &s.eligible, &s.age, &s.expired)
	return s, err
}

type snapshot struct {
	value   atomic.Pointer[sample]
	read    func(context.Context) (sample, error)
	metrics *Metrics
	timeout time.Duration
}

func (s *snapshot) refresh(parent context.Context) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	next, err := s.read(ctx)
	if err == nil {
		err = ctx.Err()
	}
	s.metrics.Refresh.Observe(time.Since(start).Seconds())
	if err == nil {
		next.last = time.Now()
		next.success = 1
	} else {
		next = sample{}
		if old := s.value.Load(); old != nil {
			next = *old
			next.success = 0
		}
	}
	s.value.Store(&next)
}

func (s *snapshot) run(ctx context.Context, interval time.Duration) {
	for ctx.Err() == nil {
		s.refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

func descriptor(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc("chronomesh_"+name, help, labels, nil)
}

var (
	states   = descriptor("jobs_by_status", "Database jobs at last successful refresh.", "status")
	eligible = descriptor("eligible_pending_jobs", "Due pending jobs with attempts left.")
	age      = descriptor("oldest_eligible_pending_age_seconds", "Age since earliest eligible scheduled time or zero when empty.")
	expired  = descriptor("expired_running_leases", "Running jobs with elapsed leases.")
	fresh    = descriptor("db_snapshot_refresh_success", "Most recent refresh succeeded.")
	last     = descriptor("db_snapshot_last_success_timestamp_seconds", "Unix time of last successful snapshot.")
)

func (s *snapshot) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{states, eligible, age, expired, fresh, last} {
		ch <- d
	}
}

func (s *snapshot) Collect(ch chan<- prometheus.Metric) {
	v := s.value.Load()
	if v == nil {
		v = &sample{}
	}
	gauge := func(d *prometheus.Desc, n float64, l ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, n, l...)
	}
	gauge(fresh, v.success)
	if v.last.IsZero() {
		return
	}
	gauge(last, float64(v.last.UnixMilli())/1000)
	for i, status := range []string{"scheduled", "pending", "running", "retry_wait", "succeeded", "dead_letter", "cancelled"} {
		gauge(states, float64(v.counts[i]), status)
	}
	gauge(eligible, float64(v.eligible))
	gauge(age, v.age)
	gauge(expired, float64(v.expired))
}
