//go:build performance && reliability && linux

package system

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Observe the same startup messages in each observability mode. Metrics
// listeners are unavailable when instrumentation is disabled.
type readinessLog struct {
	message string
	ready   atomic.Bool
}

func (l *readinessLog) Write(p []byte) (int, error) {
	if !l.ready.Load() && bytes.Contains(p, []byte(l.message)) {
		l.ready.Store(true)
	}
	return len(p), nil
}

type delivery struct{ start, end time.Time }
type bench struct {
	*trial
	*report
	samples  samples
	received map[string]delivery
	sent     map[string]time.Time
	killed   time.Time
	logs     []*bytes.Buffer
}

// Keep the role slots used by the reliability harness for process ownership and shutdown.
func (b *bench) launch(i int) {
	role := map[int]string{1: "chronomesh", 2: "scheduler", 3: "worker"}[i/10]
	if b.Name == "redis" && role == "worker" {
		role = "probe"
	}
	cmd := exec.CommandContext(b.ctx, "/app/"+role)
	snapshot := "15s"
	if b.Mode == "refresh" || b.Mode == "scrape" {
		snapshot = "1s"
	}
	if b.Mode == "slow" {
		snapshot = "1h"
	}
	poll := b.Poll
	scheduler := 100
	if b.Name == "schedule" {
		scheduler = poll
		poll = 100
	}
	port := 9100 + i
	if b.Mode == "scrape" {
		port += 100
	}
	cmd.Env = []string{
		"DATABASE_URL=" + b.dsn + fmt.Sprintf("&application_name=load%d", i), "REDIS_URL=redis://cache:6379/0",
		fmt.Sprintf("REDIS_NOTIFICATIONS_ENABLED=%t", b.Redis),
		"WORKER_ALLOWLIST=" + b.server.Listener.Addr().String(), fmt.Sprintf("WORKER_ID=w%d", i),
		fmt.Sprintf("WORKER_CONCURRENCY=%d", b.C), fmt.Sprintf("POLL_INTERVAL=%dms", poll),
		fmt.Sprintf("SCHEDULER_POLL_INTERVAL=%dms", scheduler), fmt.Sprintf("SCHEDULER_BATCH_SIZE=%d", b.Batch), fmt.Sprintf("RECOVERY_BATCH_SIZE=%d", b.Batch),
		"LEASE_DURATION=3s", "HEARTBEAT_INTERVAL=600ms", "HEARTBEAT_OPERATION_TIMEOUT=400ms", "DB_MAX_CONNS=8",
		"HTTP_ADDR=127.0.0.1:8110", "LOG_LEVEL=warn", "METRICS_SNAPSHOT_INTERVAL=" + snapshot, "METRICS_SNAPSHOT_TIMEOUT=400ms",
		fmt.Sprintf("METRICS_ENABLED=%t", b.Mode != "off"), fmt.Sprintf("%s_METRICS_ADDR=0.0.0.0:%d", map[int]string{1: "API", 2: "SCHEDULER", 3: "WORKER"}[i/10], port),
	}
	cmd.Stderr = eventLog{b.trial, i}
	var log readinessLog
	if b.Name == "observe" {
		log.message = map[int]string{1: "listening", 2: "scheduler started", 3: "worker started"}[i/10]
		cmd.Env = append(cmd.Env, "LOG_LEVEL=info")
		cmd.Stderr = &log
	}
	if b.Name == "latency" && role == "worker" {
		buf := new(bytes.Buffer)
		b.logs = append(b.logs, buf)
		cmd.Stderr = buf
		cmd.Env = append(cmd.Env, "LOG_LEVEL=info")
	}
	must(b.t, cmd.Start())
	p := &proc{cmd, make(chan error, 1)}
	b.procs[i] = p
	go func() { p.done <- cmd.Wait(); close(p.done) }()
	b.wait(role, func() bool {
		select {
		case e := <-p.done:
			b.t.Fatal(role, e)
		default:
		}
		if b.Name == "observe" {
			return log.ready.Load()
		}
		code, _ := get(b.endpoint(i) + "/readyz")
		return code == 200
	})
}
func (b *bench) receiver(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	io.Copy(io.Discard, r.Body)
	id := r.Header.Get("X-ChronoMesh-Job-ID")
	attempt := r.Header.Get("X-ChronoMesh-Attempt")
	key := id + "/" + attempt
	path := r.URL.Path
	active := b.active.Add(1)
	defer b.active.Add(-1)
	b.mu.Lock()
	b.PeakHTTP = max(b.PeakHTTP, int(active))
	if _, ok := b.received[key]; ok {
		b.t.Error("duplicate delivery", key)
	}
	b.received[key] = delivery{start: entry}
	b.mu.Unlock()
	if path == "/crash" && attempt == "1" {
		<-r.Context().Done()
		return
	}
	delay := b.Delay
	if delay < 0 {
		idx, _ := strconv.Atoi(path[1:])
		delay = []int{0, 10, 50, 100}[(idx+17)%4]
	}
	if path == "/healthy" {
		delay = 3600
	}
	time.Sleep(time.Duration(delay) * time.Millisecond)
	b.mu.Lock()
	b.received[key] = delivery{entry, time.Now()}
	b.mu.Unlock()
	if path == "/retry" && attempt == "1" {
		w.WriteHeader(503)
		return
	}
	w.WriteHeader(204)
}
func (b *bench) submitMany(n int, kind string, window time.Duration) {
	due := time.Now().UTC().Add(500 * time.Millisecond)
	start := time.Now()
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i := range n {
		if window > 0 {
			time.Sleep(time.Until(start.Add(time.Duration(i) * window / time.Duration(n))))
		}
		path := strconv.Itoa(i)
		var opts []any
		switch kind {
		case "schedule", "demo":
			if i%3 == 1 {
				path = "delay"
				opts = []any{"scheduled_at", due.Format(time.RFC3339Nano)}
			}
			if i%3 == 2 {
				path = "retry"
			}
		case "crash", "healthy":
			path = kind
		}
		data := b.body("load", path, 3, opts...)
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			sent := time.Now()
			res := post(b.api[0]+"/jobs", "", data)
			elapsed := time.Since(sent)
			b.mu.Lock()
			defer b.mu.Unlock()
			b.Submitted++
			if res.code != 201 || res.id == "" || res.unsafe {
				b.t.Errorf("submission %d", res.code)
				return
			}
			b.Accepted++
			b.sent[res.id] = sent
			b.samples.add("api", elapsed)
		})
	}
	wg.Wait()
	if b.t.Failed() {
		b.t.FailNow()
	}
}
func (b *bench) drain(n int) {
	for b.ctx.Err() == nil {
		if b.scalar("select count(*)::text from jobs where status in ('succeeded','dead_letter')") == strconv.Itoa(n) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	b.t.Fatal("drain timeout")
}
func runWorkload(s *trial, r *report, seconds int) {
	b := &bench{trial: s, report: r, samples: samples{}, received: map[string]delivery{}, sent: map[string]time.Time{}}
	b.server.Close()
	b.server = httptest.NewServer(http.HandlerFunc(b.receiver))
	b.api[0] = "http://127.0.0.1:8110/api/v1"
	start := time.Now()
	b.launch(10)
	b.launch(20)
	for i := range b.W {
		if b.Name != "api" && (b.Name != "recovery" || i == 0) {
			b.launch(30 + i)
		}
	}
	b.StartupMS = float64(time.Since(start)) / 1e6
	for _, phase := range []string{"idle", "warm"} {
		func() {
			done := b.phase(phase)
			defer done()
			if phase == "idle" {
				time.Sleep(120 * time.Millisecond)
				return
			}
			b.submitMany(16, "warm", 0)
			if b.Name != "api" {
				b.drain(16)
				if b.scalar("select count(*)::text from jobs where status='succeeded'") != "16" {
					b.t.Fatal("failed warm-up")
				}
			}
		}()
	}
	b.sql("truncate replay_requests,job_attempts,jobs,recurring_schedules")
	b.mu.Lock()
	b.Submitted = 0
	b.Accepted = 0
	b.PeakHTTP = 0
	b.received = map[string]delivery{}
	b.sent = map[string]time.Time{}
	b.samples = samples{}
	b.mu.Unlock()
	if b.Name == "schedule" || b.Name == "demo" || b.Name == "recovery" {
		b.sql(auditSQL)
	}
	if b.Mode == "scrape" {
		b.wait("Prometheus", func() bool {
			code, body := get("http://prometheus:9090/api/v1/query?query=sum(up)")
			return code == 200 && strings.Contains(body, `,"3"]`)
		})
	}
	if b.Name == "backlog" {
		tx, e := b.p.Begin(b.ctx)
		must(b.t, e)
		defer tx.Rollback(b.ctx)
		_, e = tx.Exec(b.ctx, `insert into jobs(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status)
 select 'load',$1,'POST','{}',3,200,1000,30000,'pending' from generate_series(1,$2::int)`, b.server.URL+"/0", b.N)
		must(b.t, e)
		b.Submitted = b.N
		b.Accepted = b.N
		finish := b.phase("active")
		defer func() {
			if finish != nil {
				finish()
			}
		}()
		start = time.Now()
		must(b.t, tx.Commit(b.ctx))
		b.drain(b.N)
		b.Seconds = time.Since(start).Seconds()
		finish()
		finish = nil
	} else {
		b.measure(seconds)
	}
	b.verify()
	done := b.phase("quiet")
	time.Sleep(200 * time.Millisecond)
	done()
	for i := range b.procs {
		b.stop(i, false)
	}
	if b.Name == "latency" {
		b.workerDurations()
	}
}

// Read after Wait has joined the stderr copier. Exclude warm-up job IDs.
func (b *bench) workerDurations() {
	for _, buf := range b.logs {
		dec := json.NewDecoder(buf)
		for {
			var row struct {
				ID         string `json:"job_id"`
				Msg        string
				Duration   time.Duration
				Completion time.Duration `json:"completion_duration"`
			}
			err := dec.Decode(&row)
			if err == io.EOF {
				break
			}
			must(b.t, err)
			if row.Msg == "execution recorded" && !b.sent[row.ID].IsZero() {
				b.samples.add("workerHTTP", row.Duration)
				b.samples.add("persistAck", row.Completion)
			}
		}
	}
	if len(b.samples["workerHTTP"]) != b.N {
		b.t.Fatal("missing worker durations")
	}
	for _, k := range []string{"workerHTTP", "persistAck"} {
		b.Latency[k] = distribution(b.samples[k])
	}
}

func (b *bench) measure(seconds int) {
	finish := b.phase("active")
	defer finish()
	start := time.Now()
	switch b.Name {
	case "recovery":
		b.submitMany(b.N, "crash", 0)
		b.wait("blocked attempts", func() bool { return int(b.active.Load()) == b.N })
		b.stop(30, true)
		b.killed = time.Now()
		b.launch(31)
		b.submitMany(1, "healthy", 0)
	case "schedule":
		b.sql(`insert into recurring_schedules(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,cron_expression,next_run_at)
 select 'cron',$1,'POST','{}',3,200,1000,30000,'0 0 1 1 *',now()+interval '500 ms' from generate_series(1,8)`, b.server.URL+"/cron")
		b.submitMany(b.N, b.Name, 0)
	case "sustained":
		window := time.Duration(seconds) * time.Second
		b.submitMany(b.N, b.Name, window)
		time.Sleep(time.Until(start.Add(window)))
		b.Values["windowSuccess"] = number(b.scalar("select count(*)::text from jobs where status='succeeded'"))
		b.Values["windowSeconds"] = time.Since(start).Seconds()
	case "redis":
		var window time.Duration
		if b.Mode == "sparse" {
			window = 1200 * time.Millisecond
		}
		b.submitMany(b.N, b.Name, window)
	default:
		b.submitMany(b.N, b.Name, 0)
	}
	if b.Name == "api" {
		b.Seconds = time.Since(start).Seconds()
		b.APIrate = float64(b.Accepted) / b.Seconds
		return
	}
	expected := b.Accepted
	if b.Name == "schedule" {
		expected += 8
	}
	b.drain(expected)
	b.Seconds = time.Since(start).Seconds()
	if b.Name == "demo" {
		for id := range b.sent {
			code, body := get(b.api[0] + "/jobs/" + id)
			var j struct {
				ID, Status string
				Attempts   int    `json:"attempt_count"`
				URL        string `json:"target_url"`
			}
			must(b.t, json.Unmarshal([]byte(body), &j))
			if code != 200 || j.ID != id || j.Status != "succeeded" {
				b.t.Fatal("inspection mismatch")
			}
			b.Demo = append(b.Demo, fmt.Sprintf("%s %s %s attempts=%d", j.URL[len(b.server.URL):], id, j.Status, j.Attempts))
		}
	}
}
