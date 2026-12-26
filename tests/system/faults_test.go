//go:build reliability && linux

package system

import (
	"fmt"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

func (s *trial) owner(id string) int {
	w := s.scalar("select worker_id from jobs where id=$1", id)
	i, err := strconv.Atoi(w[1:])
	must(s.t, err)
	return i
}
func (s *trial) block(query string, args ...any) pgx.Tx {
	tx, err := s.p.Begin(s.ctx)
	must(s.t, err)
	s.t.Cleanup(func() { tx.Rollback(s.ctx) })
	_, err = tx.Exec(s.ctx, query, args...)
	must(s.t, err)
	return tx
}
func (s *trial) blocked(i int, pattern string) {
	s.wait(fmt.Sprintf("slot %d waiting on %s", i, pattern), func() bool {
		return s.scalar(`select count(*)::text from pg_stat_activity where application_name=$1 and wait_event_type='Lock' and query like $2`, fmt.Sprintf("cmtest-%d", i), pattern) != "0"
	})
}

func (s *trial) crashes() {
	// The receiver records the request before any response. A downstream ledger
	// keyed by job ID retains a single entry even when a replacement calls again.
	for _, path := range []string{"renew", "complete", "retry-crash"} {
		release := s.hold(path)
		expected := expect{"succeeded", 2}
		if path == "retry-crash" {
			expected.state = "dead_letter"
		}
		id := s.submit(path, 2, expected)
		delivery := 1
		if path == "retry-crash" {
			delivery = 2
		}
		s.wait(path, func() bool { return s.calls(id) == delivery })
		i := s.owner(id)
		var c postgres.ClaimedJob
		c.JobID = id
		must(s.t, s.p.QueryRow(s.ctx, "select id::text,worker_id,claim_token::text,attempt_number from job_attempts where job_id=$1 and status='running'", id).Scan(&c.AttemptID, &c.WorkerID, &c.ClaimToken, &c.AttemptNumber))
		tx := s.block("select id from jobs where id=$1 for update", id)
		if path == "complete" {
			release()
			s.blocked(i, "SELECT j.attempt_count,%")
		} else {
			s.blocked(i, "SELECT 1%")
		}
		s.stop(i, true)
		must(s.t, tx.Rollback(s.ctx))
		if path != "complete" {
			release()
		}
		s.assert()
		s.state(id, expected.state)
		r := postgres.NewJobs(s.p)
		if err := r.Complete(s.ctx, c, job.ExecutionResult{HTTPStatus: 200}); err != postgres.ErrOwnershipLost {
			s.t.Fatal("stale completion", err)
		}
		if _, err := r.RenewLease(s.ctx, c, time.Minute); err != postgres.ErrOwnershipLost {
			s.t.Fatal("resurrected lease")
		}
		if s.scalar("select status from job_attempts where id=$1", c.AttemptID) != "abandoned" {
			s.t.Fatal("missing abandonment")
		}
		s.t.Log(path, "killed", i, "HTTP deliveries", s.calls(id), "distinct job IDs", 1)
		s.start(i)
	}
	if s.sum(2, "job_attempts_abandoned_total") != 3 || s.sum(2, `expired_jobs_recovered_total{status="dead_letter"}`) != 1 {
		s.t.Fatal("recovery accounting")
	}
}

func (s *trial) interruptDatabase() {
	release := s.hold("database")
	id := s.submit("database", 2, expect{"succeeded", 2})
	s.wait("HTTP before database outage", func() bool { return s.calls(id) == 1 })
	i := s.owner(id)
	body := s.metrics(10)
	s.wait("initial snapshot", func() bool { body = s.metrics(10); return metric(body, "chronomesh_db_snapshot_refresh_success") == 1 })
	s.fault("db-pause")
	paused := true
	defer func() {
		if paused {
			s.fault("db-resume")
		}
	}()
	s.wait("stale snapshot", func() bool { return metric(s.metrics(10), "chronomesh_db_snapshot_refresh_success") == 0 })
	stale := s.metrics(10)
	if metric(stale, "chronomesh_db_snapshot_last_success_timestamp_seconds") < metric(body, "chronomesh_db_snapshot_last_success_timestamp_seconds") || metric(stale, "chronomesh_jobs_by_status") == 0 {
		s.t.Fatal("lost snapshot")
	}
	if code, _ := get(ops(10) + "/healthz"); code != 200 {
		s.t.Fatal("liveness", code)
	}
	if code, _ := get(ops(i) + "/readyz"); code != 503 {
		s.t.Fatal("readiness", code)
	}
	response := post(s.api[0]+"/jobs", "outage", s.body("paused", "ok", 1))
	if response.unsafe || (response.code != 500 && response.code != 503) {
		s.t.Fatal("unsafe or unbounded database outage", response.code)
	}
	s.wait("lease cutoff", func() bool {
		return s.active.Load() == 0 && metric(s.metrics(i), `chronomesh_worker_ownership_losses_total{reason="deadline"}`) > 0
	})
	if s.calls(id) != 1 || metric(s.metrics(i), `chronomesh_lease_renewals_total{outcome="timeout"}`) == 0 {
		s.t.Fatal("outage execution or renewal", s.calls(id), metric(s.metrics(i), "chronomesh_lease_renewals_total"))
	}
	s.t.Log("paused API", response.code, "stale=1 lease deadline observed")
	s.t.Log("paused worker stop", s.stop(i, false))
	release()
	s.fault("db-resume")
	paused = false
	s.wait("database back", func() bool { return s.p.Ping(s.ctx) == nil })
	// A request sent before a timeout can commit after the client disconnects.
	// Resolve this explicitly from the ledger instead of resubmitting.
	s.state(id, "succeeded")
	s.fault("db-restart")
	s.wait("pool reconnect", func() bool { return s.p.Ping(s.ctx) == nil })
	// The cache can still contain a pre-restart success. Require a
	// newer sample and exercise both public read paths before writing.
	restartSample := metric(s.metrics(10), "chronomesh_db_snapshot_last_success_timestamp_seconds")
	s.wait("snapshot refreshed", func() bool {
		b := s.metrics(10)
		return metric(b, "chronomesh_db_snapshot_refresh_success") == 1 && metric(b, "chronomesh_db_snapshot_last_success_timestamp_seconds") > restartSample
	})
	for _, base := range s.api {
		s.wait("API reconnected", func() bool { code, _ := get(base + "/jobs"); return code == 200 })
	}
	s.start(i)
	if alt := s.scalar("select coalesce(max(id::text),'') from jobs where idempotency_key='outage'"); alt != "" {
		s.want[alt] = success
		s.state(alt, "succeeded")
		s.t.Log("timeout committed after disconnect")
	} else {
		s.t.Log("timeout no durable row")
	}
	s.assert()
}

func (s *trial) drain() {
	// Give one worker exactly two slots and drain them together.
	for i := 31; i <= 33; i++ {
		s.stop(i, false)
	}
	release := s.hold("drain")
	a := s.submit("drain", 1, success)
	b := s.submit("drain", 1, success)
	s.wait("full worker", func() bool { return s.calls(a) == 1 && s.calls(b) == 1 && s.sum(3, "worker_active_jobs") == 2 })
	tx := s.block("select id from jobs where id=$1 for update", a)
	s.blocked(30, "SELECT 1%")
	// Start shutdown while a renewal is in flight. Observe another heartbeat
	// through PostgreSQL after the listener closes, then release the HTTP calls.
	old := s.scalar("select updated_at::text from jobs where id=$1", a)
	child := s.procs[30]
	start := time.Now()
	must(s.t, child.cmd.Process.Signal(syscall.SIGTERM))
	s.wait("listener closed", func() bool { code, _ := get(ops(30) + "/healthz"); return code == 0 })
	must(s.t, tx.Rollback(s.ctx))
	s.wait("heartbeat during drain", func() bool { return s.scalar("select updated_at::text from jobs where id=$1", a) != old })
	tx = s.block("select id from jobs where id=$1 for update", b)
	release()
	s.blocked(30, "SELECT j.attempt_count,%")
	must(s.t, tx.Rollback(s.ctx))
	select {
	case err := <-child.done:
		must(s.t, err)
	case <-time.After(6 * time.Second):
		s.t.Fatal("drain timeout")
	}
	delete(s.procs, 30)
	s.t.Log("two occupied slots drained", time.Since(start))
	s.state(a, "succeeded")
	s.state(b, "succeeded")
	for i := 30; i <= 33; i++ {
		s.start(i)
	}
}

func (s *trial) restartSchedulers() {
	tx := s.block("lock table jobs in access exclusive mode")
	for _, i := range []int{20, 21} {
		s.start(i)
		s.blocked(i, "%due%")
	}
	s.stop(20, true)
	s.stop(21, false)
	// Observe an actual API request and a metrics refresh waiting on the table.
	done := make(chan int, 1)
	go func() { code, _ := get(s.api[0] + "/jobs"); done <- code }()
	s.blocked(10, "SELECT %")
	s.blocked(10, "WITH queue%")
	must(s.t, s.procs[10].cmd.Process.Signal(syscall.SIGTERM))
	s.wait("API stopped accepting", func() bool { code, _ := get(ops(10) + "/healthz"); return code == 0 })
	must(s.t, tx.Rollback(s.ctx))
	if code := <-done; code != 200 {
		s.t.Fatal("in-flight API response", code)
	}
	select {
	case err := <-s.procs[10].done:
		must(s.t, err)
	case <-time.After(6 * time.Second):
		s.t.Fatal("API shutdown timeout")
	}
	delete(s.procs, 10)
	s.start(10)
	s.assert()
	s.start(20)
	s.start(21)
}
