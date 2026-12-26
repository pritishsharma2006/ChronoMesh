//go:build reliability && linux

package system

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
	"github.com/redis/go-redis/v9"
)

type proc struct {
	cmd  *exec.Cmd
	done chan error
}
type trial struct {
	t       *testing.T
	ctx     context.Context
	dsn     string
	p       *pgxpool.Pool
	cache   *redis.Client
	server  *httptest.Server
	procs   map[int]*proc
	api     [2]string
	want    map[string]expect
	mu      sync.Mutex
	hits    map[string]int
	credits map[string]bool
	holds   map[string]chan struct{}
	active  atomic.Int64
	conns   atomic.Int64
	logs    atomic.Int64
	inv     int
}
type expect struct {
	state    string
	attempts int
}

func newTrial(t *testing.T) *trial {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	dsn := testdb.Isolated(t, ctx)
	p := pool(t, ctx, dsn)
	must(t, postgres.Migrate(ctx, p))
	s := &trial{t: t, ctx: ctx, p: p, dsn: dsn, procs: map[int]*proc{}, hits: map[string]int{}, holds: map[string]chan struct{}{}, want: map[string]expect{}}
	s.credits = make(map[string]bool)
	s.server = httptest.NewUnstartedServer(http.HandlerFunc(s.receive))
	s.server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			s.conns.Add(1)
		case http.StateClosed, http.StateHijacked:
			s.conns.Add(-1)
		}
	}
	s.server.Start()
	s.cache = redis.NewClient(&redis.Options{Addr: "cache:6379", DialTimeout: time.Second, MaxRetries: -1})
	t.Cleanup(func() {
		for _, child := range s.procs {
			child.cmd.Process.Kill()
			<-child.done
		}
		s.cache.Close()
		s.server.CloseClientConnections()
		s.server.Close()
	})
	return s
}

func (s *trial) wait(label string, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for s.ctx.Err() == nil && time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(35 * time.Millisecond)
	}
	s.t.Fatal("condition timed out:", label)
}

func (s *trial) fault(action string) {
	s.t.Log("fault", action)
	must(s.t, os.WriteFile("/control/next", []byte(action), 0600))
	must(s.t, os.Rename("/control/next", "/control/request"))
	s.wait(action, func() bool { _, err := os.Stat("/control/request"); return os.IsNotExist(err) })
}

func (s *trial) sql(query string, args ...any) {
	_, err := s.p.Exec(s.ctx, query, args...)
	must(s.t, err)
}
func (s *trial) scalar(query string, args ...any) string {
	s.t.Helper()
	var result string
	must(s.t, s.p.QueryRow(s.ctx, query, args...).Scan(&result))
	return result
}
func (s *trial) assert() {
	s.t.Helper()
	must(s.t, check(s.ctx, s.p))
	s.inv++
}

var client = &http.Client{Timeout: 7 * time.Second}

func get(url string) (int, string) {
	res, err := client.Get(url)
	if err != nil {
		return 0, ""
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return 0, ""
	}
	return res.StatusCode, string(data)
}
func ops(i int) string { return fmt.Sprintf("http://127.0.0.1:%d", 9100+i) }
func metric(body, prefix string) float64 {
	var total float64
	for line := range strings.SplitSeq(body, "\n") {
		name, value, _ := strings.Cut(line, " ")
		if name == prefix || strings.HasPrefix(name, prefix+"{") {
			v, _ := strconv.ParseFloat(value, 64)
			total += v
		}
	}
	return total
}
func (s *trial) metrics(i int) string {
	code, body := get(ops(i) + "/metrics")
	if code != 200 {
		s.t.Fatal("metrics unreachable", i)
	}
	return body
}
func (s *trial) sum(role int, key string) float64 {
	var n float64
	for i := range s.procs {
		if i/10 == role {
			n += metric(s.metrics(i), "chronomesh_"+key)
		}
	}
	return n
}

// Copy only a count and safe startup/transition fields. Never relay stderr.
type eventLog struct {
	s    *trial
	slot int
}

func (l eventLog) Write(b []byte) (int, error) {

	var record struct{ Msg, Level string }
	if json.Unmarshal(b, &record) == nil {
		l.s.logs.Add(1)
		if strings.Contains(record.Msg, "failed") && record.Level == "ERROR" && l.s.ctx.Err() == nil {
			switch record.Msg {
			case "worker failed", "server failed", "scheduler failed", "invalid configuration":
				l.s.t.Log("startup error", l.slot, record.Msg)
			}
		}
	}
	return len(b), nil
}
func (s *trial) start(i int) {
	if s.procs[i] != nil {
		s.t.Fatal("duplicate start", i)
	}
	role := map[int]string{1: "chronomesh", 2: "scheduler", 3: "worker"}[i/10]
	cmd := exec.CommandContext(s.ctx, "/app/"+role)
	env := []string{
		"DATABASE_URL=" + s.dsn + fmt.Sprintf("&application_name=cmtest-%d", i), "REDIS_URL=redis://cache:6379/0", "REDIS_OPERATION_TIMEOUT=150ms",
		"WORKER_ALLOWLIST=" + s.server.Listener.Addr().String(), fmt.Sprintf("WORKER_ID=w%d", i),
		fmt.Sprintf("WORKER_CONCURRENCY=%d", 2+i%4), "POLL_INTERVAL=300ms", "SCHEDULER_POLL_INTERVAL=150ms",
		"SCHEDULER_BATCH_SIZE=7", "RECOVERY_BATCH_SIZE=3", "LEASE_DURATION=3s", "HEARTBEAT_INTERVAL=600ms",
		"HEARTBEAT_OPERATION_TIMEOUT=400ms", "SHUTDOWN_TIMEOUT=5s", "METRICS_SNAPSHOT_INTERVAL=1s",
		"METRICS_SNAPSHOT_TIMEOUT=400ms", "DB_MAX_CONNS=6",
		fmt.Sprintf("%s_METRICS_ADDR=0.0.0.0:%d", map[int]string{1: "API", 2: "SCHEDULER", 3: "WORKER"}[i/10], 9100+i),
	}
	if i/10 == 1 {
		addr := fmt.Sprintf("127.0.0.1:%d", 8100+i)
		s.api[i%10] = "http://" + addr + "/api/v1"
		env = append(env, "HTTP_ADDR="+addr)
	}
	cmd.Env = env
	cmd.Stderr = eventLog{s, i}
	must(s.t, cmd.Start())
	child := &proc{cmd, make(chan error, 1)}
	s.procs[i] = child
	go func() { child.done <- cmd.Wait(); close(child.done) }()
	s.wait(role+" ready", func() bool {
		select {
		case err := <-child.done:
			s.t.Fatal(role, "exited", err)
		default:
		}
		code, _ := get(ops(i) + "/readyz")
		return code == 200
	})
}
func (s *trial) stop(i int, kill bool) time.Duration {
	s.t.Helper()
	child := s.procs[i]
	start := time.Now()
	sig := syscall.SIGTERM
	if kill {
		sig = syscall.SIGKILL
	}
	must(s.t, child.cmd.Process.Signal(sig))
	select {
	case err := <-child.done:
		delete(s.procs, i)
		if kill {
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != sig {
				s.t.Fatal("expected SIGKILL")
			}
		} else {
			must(s.t, err)
		}
	case <-time.After(8 * time.Second):
		s.t.Fatal("shutdown stalled", i)
	}
	if code, _ := get(ops(i) + "/healthz"); code != 0 {
		s.t.Fatal("listener leaked", i)
	}
	return time.Since(start)
}

type reply struct {
	code   int
	id     string
	unsafe bool
}

func post(url, key string, body []byte) reply {
	req, err := http.NewRequest("POST", url, bytes.NewReader(body))
	if err != nil {
		return reply{}
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := client.Do(req)
	if err != nil {
		return reply{}
	}
	defer res.Body.Close()
	var j struct{ ID string }
	data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil || json.Unmarshal(data, &j) != nil {
		return reply{}
	}
	return reply{res.StatusCode, j.ID, bytes.Contains(data, []byte("claim_token")) || bytes.Contains(data, []byte("postgres://")) || bytes.Contains(data, []byte("private_fault"))}
}
func (s *trial) request(path, key string, body []byte, code int) string {
	s.t.Helper()
	r := post(s.api[0]+path, key, body)
	if r.code != code || r.unsafe {
		s.t.Fatal(path, "expected", code, "got", r.code, "unsafe", r.unsafe)
	}
	return r.id
}

func (s *trial) body(name, path string, budget int, extra ...any) []byte {
	obj := map[string]any{"name": name, "target_url": s.server.URL + "/" + path, "max_attempts": budget, "initial_backoff_ms": 200, "timeout_ms": 30000}
	for i := 0; i < len(extra); i += 2 {
		obj[extra[i].(string)] = extra[i+1]
	}
	data, err := json.Marshal(obj)
	must(s.t, err)
	return data
}
func (s *trial) submit(path string, budget int, want expect, extra ...any) string {
	id := s.request("/jobs", "", s.body(path, path, budget, extra...), 201)
	s.want[id] = want
	return id
}
func (s *trial) state(id, state string) {
	s.wait(state, func() bool { return s.scalar("select status from jobs where id=$1", id) == state })
}
func (s *trial) hold(path string) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan struct{})
	s.holds[path] = ch
	return func() { close(ch) }
}
func (s *trial) calls(id string) int { s.mu.Lock(); defer s.mu.Unlock(); return s.hits[id] }
func (s *trial) receive(w http.ResponseWriter, r *http.Request) {
	s.active.Add(1)
	defer s.active.Add(-1)
	// Drain the small request before holding the response. net/http starts
	// monitoring the peer disconnect only after the request body reaches EOF.
	if _, err := io.Copy(io.Discard, io.LimitReader(r.Body, 4096)); err != nil {
		s.t.Error("request interrupted before barrier")
		return
	}
	id := r.Header.Get("X-ChronoMesh-Job-ID")
	n, err := strconv.Atoi(r.Header.Get("X-ChronoMesh-Attempt"))
	if !postgres.ValidID(id) || err != nil || n < 1 {
		s.t.Error("missing execution identity")
	}
	for h := range r.Header {
		if strings.Contains(strings.ToLower(h), "token") || strings.Contains(strings.ToLower(h), "worker") || strings.Contains(strings.ToLower(h), "claim") {
			s.t.Error("ownership header")
		}
	}
	path := strings.TrimPrefix(r.URL.Path, "/")
	s.mu.Lock()
	s.hits[id]++
	// Compare non-idempotent delivery with an atomic downstream credit ledger.
	if !s.credits[id] {
		s.credits[id] = true
	}
	gate := s.holds[path]
	s.mu.Unlock()
	if gate != nil && !(path == "retry-crash" && n == 1) {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		case <-time.After(35 * time.Second):
			s.t.Error("receiver timeout")
			return
		}
	}
	switch path {
	case "reject":
		w.WriteHeader(400)
		return
	case "retry", "retry-crash":
		if n == 1 {
			w.WriteHeader(503)
			return
		}
	case "exhaust":
		w.WriteHeader(503)
		return
	case "long":
		select {
		case <-time.After(3500 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
	}
	w.WriteHeader(204)
}
