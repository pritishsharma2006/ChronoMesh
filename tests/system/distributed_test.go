//go:build reliability && linux

package system

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"
)

const channel = "chronomesh:v1:jobs:available"

var success = expect{"succeeded", 1}

func TestDistributed(t *testing.T) {
	for _, seed := range []uint64{13, 137, 1307} {
		if !t.Run(fmt.Sprint(seed), func(t *testing.T) {
			s := newTrial(t)
			s.run(seed)
		}) {
			return
		}
	}
}
func (s *trial) resources() map[string]int {
	out := map[string]int{}
	for i := range s.procs {
		body := s.metrics(i)
		for _, name := range []string{"go_goroutines", "chronomesh_worker_active_jobs", "chronomesh_db_pool_connections", "chronomesh_db_pool_acquired", "chronomesh_redis_subscription_connected"} {
			out[name] += int(metric(body, name))
		}
	}
	out["receiver_sockets"] = int(s.conns.Load())
	return out
}
func (s *trial) promReady() {
	s.wait("eight healthy scrape targets", func() bool {
		code, body := get("http://prometheus:9090/api/v1/query?query=up")
		return code == 200 && strings.Count(body, `,"1"]`) == 8
	})
}
func (s *trial) redisUp() int64 {
	start := time.Now()
	s.fault("redis-up")
	s.wait("four subscriptions", func() bool { return s.sum(3, "redis_subscription_connected") == 4 })
	return time.Since(start).Milliseconds()
}
func (s *trial) burst() {
	start := time.Now()
	scans := s.sum(3, "worker_wakeups_total")
	initial := s.sum(3, `redis_notifications_received_total{outcome="valid"}`)
	before := s.resources()["go_goroutines"]
	pipe := s.cache.Pipeline()
	for range 500 {
		pipe.Publish(s.ctx, channel, "invalid")
		pipe.Publish(s.ctx, channel, `{"version":1,"type":"jobs_available"}`)
	}
	_, err := pipe.Exec(s.ctx)
	must(s.t, err)
	s.wait("all workers received broadcast", func() bool { return s.sum(3, `redis_notifications_received_total{outcome="valid"}`) == initial+2000 })
	delta := s.sum(3, "worker_wakeups_total") - scans
	if s.sum(3, `redis_notifications_received_total{outcome="ignored"}`) < 2000 || delta > 16+60*time.Since(start).Seconds() || s.resources()["go_goroutines"] > before+64 {
		s.t.Fatal("unbounded notifications or invalid message handling", delta)
	}
	s.t.Log("broadcast 4000 deliveries, extra scans", delta)
}

func (s *trial) run(seed uint64) {
	t := s.t
	start := time.Now()
	for _, i := range []int{10, 11, 20, 21, 30, 31, 32, 33} {
		s.start(i)
	}
	s.promReady()
	if s.sum(3, "redis_subscription_connected") != 0 {
		t.Fatal("expected Redis outage")
	}
	before := s.resources()
	mark := time.Now()
	first := s.submit("ok", 2, success)
	s.state(first, "succeeded")
	fallback := time.Since(mark).Milliseconds()
	if s.sum(1, `redis_notifications_published_total{outcome="error"}`) < 1 {
		t.Fatal("missing publication failure")
	}
	s.redisUp()
	s.burst()
	s.assert()
	// A verified HTTP side effect precedes each process kill.
	s.crashes()
	s.interruptDatabase()
	s.drain()
	s.wait("restored workers", func() bool { return s.sum(3, "redis_subscription_connected") == 4 })
	release := s.hold("offline")
	offline := s.submit("offline", 2, success)
	s.wait("active at Redis stop", func() bool { return s.calls(offline) == 1 })
	s.fault("redis-down")
	s.wait("disconnected", func() bool { return s.sum(3, "redis_subscription_connected") == 0 })
	release()
	s.state(offline, "succeeded")
	for i := range s.procs {
		if code, _ := get(ops(i) + "/readyz"); code != 200 {
			t.Fatal("Redis impaired readiness", i)
		}
	}
	s.idempotency()
	s.assert()
	s.mixed(seed)
	reconnect := s.redisUp()
	s.wait("catch-up", func() bool { return s.sum(3, "redis_reconnections_total") >= 4 })
	s.promReady()
	s.verify()
	after := s.resources()
	if after["chronomesh_worker_active_jobs"] != 0 || after["receiver_sockets"] != 0 || after["chronomesh_db_pool_connections"] > 48 {
		t.Fatal("resources", after)
	}
	s.mu.Lock()
	credits := len(s.credits)
	deliveries := 0
	for _, count := range s.hits {
		deliveries += count
	}
	s.mu.Unlock()
	if credits != len(s.want)-50 {
		t.Fatal("receiver ledger mismatch", credits)
	}
	stats := map[string]any{"credited": credits, "deliveries": deliveries, "seed": seed, "fallback_ms": fallback, "reconnect_ms": reconnect, "checks": s.inv, "baseline": before, "final": after, "jobs": len(s.want), "attempts": s.scalar("select count(*)::text from job_attempts"), "outcomes": s.scalar("select json_object_agg(status,n)::text from (select status,count(*) n from jobs group by status)t"), "logs": s.logs.Load(), "window_ms": time.Since(start).Milliseconds()}
	for _, i := range []int{30, 31, 32, 33, 20, 21, 10, 11} {
		s.stop(i, false)
	}
	s.wait("released subscriptions and process pools", func() bool {
		n, err := s.cache.PubSubNumSub(s.ctx, channel).Result()
		return err == nil && n[channel] == 0 && s.scalar("select count(*)::text from pg_stat_activity where application_name like 'cmtest-%'") == "0"
	})
	s.fault("redis-down")
	data, err := json.Marshal(stats)
	must(t, err)
	t.Logf("EVIDENCE %s", data)
}

func (s *trial) racePost(path, key string, body []byte) string {
	var replies [16]reply
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := range replies {
		wg.Go(func() { <-gate; replies[i] = post(s.api[i%2]+path, key, body) })
	}
	close(gate)
	wg.Wait()
	created := 0
	for _, r := range replies {
		if r.code == 201 {
			created++
		} else if r.code != 200 {
			s.t.Fatal("idempotency", r.code)
		}
		if r.unsafe || r.id == "" || r.id != replies[0].id {
			s.t.Fatal("divergent job")
		}
	}
	if created != 1 {
		s.t.Fatal("creation count", created)
	}
	return replies[0].id
}

// Mix equivalent and conflicting requests on both servers after a known
// reservation. No racer may replace it or report a second creation.
func (s *trial) contend(path, other string, body, different []byte, id string) {
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := range 16 {
		wg.Go(func() {
			<-gate
			p, b, code := path, body, 200
			if i%4 >= 2 {
				p, b, code = other, different, 409
			}
			r := post(s.api[i%2]+p, "same", b)
			if r.code != code || r.unsafe || (code == 200 && r.id != id) {
				s.t.Error("reservation conflict", r.code, code)
			}
		})
	}
	close(gate)
	wg.Wait()
}
func (s *trial) idempotency() {
	body := s.body("stable", "retry", 2)
	id := s.racePost("/jobs", "same", body)
	s.want[id] = expect{"succeeded", 2}
	s.state(id, "succeeded")
	s.contend("/jobs", "/jobs", body, s.body("different", "ok", 2), id)
	source := s.submit("reject", 3, expect{"dead_letter", 1})
	s.state(source, "dead_letter")
	original := func() string {
		return s.scalar("select (to_jsonb(j)||jsonb_build_object('attempts',jsonb_agg(a)))::text from jobs j join job_attempts a on a.job_id=j.id where j.id=$1 group by j.id", source)
	}
	before := original()
	path := "/dead-letter/jobs/" + source + "/replay"
	s.sql(`CREATE FUNCTION reject_mapping() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private_fault'; END $$;
 CREATE CONSTRAINT TRIGGER reject_mapping AFTER INSERT ON replay_requests DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_mapping()`)
	s.request(path, "same", nil, 500)
	if s.sum(1, `job_replays_total{outcome="created"}`) != 0 || s.scalar("select count(*)::text from replay_requests") != "0" {
		s.t.Fatal("counted rollback")
	}
	s.sql("DROP TRIGGER reject_mapping ON replay_requests")
	child := s.racePost(path, "same", nil)
	s.want[child] = expect{"dead_letter", 1}
	s.state(child, "dead_letter")
	next := "/dead-letter/jobs/" + child + "/replay"
	s.contend(path, next, nil, nil, child)
	grand := s.request(next, "second", nil, 201)
	s.want[grand] = expect{"dead_letter", 1}
	s.state(grand, "dead_letter")
	for _, i := range []int{10, 11} {
		s.stop(i, false)
		s.start(i)
	}
	if s.request(path, "same", nil, 200) != child || s.request("/jobs", "same", body, 200) != id || before != original() || s.scalar("select count(*)::text from replay_requests") != "2" {
		s.t.Fatal("restart or history mismatch")
	}
}

func (s *trial) mixed(seed uint64) {
	// Accumulate work while both schedulers are stopped.
	s.stop(20, true)
	s.stop(21, true)
	s.fault("prom-down")
	waiting := s.submit("retry", 3, expect{"cancelled", 1})
	s.state(waiting, "retry_wait")
	s.request("/jobs/"+waiting+"/cancel", "", nil, 200)
	rng := rand.New(rand.NewPCG(seed, 17))
	type entry struct {
		body   []byte
		want   expect
		cancel bool
		id     string
	}
	jobs := make([]entry, 500)
	for i := range jobs {
		path := "ok"
		w := success
		extra := []any{"priority", rng.IntN(11) - 5}
		switch i % 10 {
		case 0:
			path = "retry"
			w.attempts = 2
		case 1:
			path = "exhaust"
			w = expect{"dead_letter", 2}
		case 2:
			path = "reject"
			w = expect{"dead_letter", 1}
		case 3:
			extra = append(extra, "scheduled_at", time.Now().Add(2*time.Hour).UTC())
			w = expect{"cancelled", 0}
		case 4, 5:
			extra = append(extra, "scheduled_at", time.Now().Add(5*time.Second).UTC())
		case 6:
			if i < 40 {
				path = "long"
			}
		}
		jobs[i] = entry{s.body(fmt.Sprintf("seed-%d-%d", seed, i), path, 2, extra...), w, i%10 == 3, ""}
	}
	rng.Shuffle(len(jobs), func(i, j int) { jobs[i], jobs[j] = jobs[j], jobs[i] })

	var wg sync.WaitGroup
	for lane := range 8 {
		wg.Go(func() {
			for i := lane; i < len(jobs); i += 8 {
				j := &jobs[i]
				r := post(s.api[lane%2]+"/jobs", "", j.body)
				if r.code != 201 || r.unsafe || r.id == "" {
					s.t.Error("mixed submit", r.code)
					return
				}
				j.id = r.id
				if j.cancel && post(s.api[lane%2]+"/jobs/"+r.id+"/cancel", "", nil).code != 200 {
					s.t.Error("cancel failed")
					return
				}
			}
		})
	}
	wg.Wait()
	if s.t.Failed() {
		s.t.FailNow()
	}
	for _, j := range jobs {
		s.want[j.id] = j.want
	}
	schedule := s.request("/schedules", "", s.body("annual", "ok", 2, "cron_expression", "0 0 1 1 *"), 201)
	s.sql("update recurring_schedules set next_run_at=date_trunc('year',now())-interval '2 years' where id=$1", schedule)
	s.wait("retry, delayed and recurring backlogs", func() bool {
		return s.scalar(`select (count(*) filter(where status='retry_wait')=100 and count(*) filter(where status='scheduled' and scheduled_at<=now())=100 and count(*) filter(where status in ('running','pending'))=0)::text from jobs`) == "true"
	})
	s.assert()
	if s.scalar(`select count(*)::text from jobs j join job_attempts a on a.job_id=j.id where j.status='retry_wait' and (j.scheduled_at-a.completed_at not between interval '100 ms' and interval '200 ms' or j.attempt_count<>1)`) != "0" {
		s.t.Fatal("persisted jitter")
	}
	// Force both schedulers to block in their first phase, crash, then restart.
	s.restartSchedulers()
	s.wait("three catch-up occurrences", func() bool { return s.scalar("select count(*)::text from jobs where schedule_id=$1", schedule) == "3" })
	for _, id := range strings.Split(s.scalar("select string_agg(id::text,',') from jobs where schedule_id=$1", schedule), ",") {
		s.want[id] = success
	}
	s.wait("terminal workload", func() bool {
		s.assert()
		return s.scalar("select count(*)::text from jobs where status not in ('dead_letter','cancelled','succeeded')") == "0"
	})
	s.fault("prom-up")
	if s.sum(2, "scheduler_jobs_promoted_total") != 100 || s.sum(2, "job_retries_promoted_total") != 100 || s.sum(2, "scheduler_occurrences_created_total") < 3 || s.sum(3, "job_retries_scheduled_total") < 100 || s.sum(3, "jobs_dead_lettered_total") < 100 || s.sum(3, `lease_renewals_total{outcome="success"}`) < 4 {
		s.t.Fatal("missing transitions")
	}
}

func (s *trial) verify() {
	s.wait("receiver drained", func() bool { return s.active.Load() == 0 && s.conns.Load() == 0 && s.sum(3, "worker_active_jobs") == 0 })
	s.assert()
	rows, err := s.p.Query(s.ctx, "select id::text,status,attempt_count from jobs")
	must(s.t, err)
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id string
		var got expect
		must(s.t, rows.Scan(&id, &got.state, &got.attempts))
		if expected, ok := s.want[id]; !ok || got != expected || s.calls(id) != got.attempts {
			s.t.Fatalf("job %s expected %v got %v HTTP calls %d", id, expected, got, s.calls(id))
		}
		count++
	}
	must(s.t, rows.Err())
	if s.scalar(`select count(*)::text from jobs j join job_attempts a on j.id=a.job_id and j.attempt_count=a.attempt_number where j.status<>'cancelled' and a.started_at<j.scheduled_at`) != "0" {
		s.t.Fatal("claim before persisted eligibility")
	}
	if count != len(s.want) {
		s.t.Fatal("lost jobs", count, len(s.want))
	}
	if s.scalar(`select count(*)::text from job_attempts a join job_attempts b on a.job_id=b.job_id and b.attempt_number=a.attempt_number+1 where a.status='failed' and b.started_at<a.completed_at+interval '100 milliseconds'`) != "0" {
		s.t.Fatal("early retry")
	}
	s.t.Log("expected jobs matched", count, "attempts", s.scalar("select count(*)::text from job_attempts"))
}
