package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/notify"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
	"github.com/pritishsharma2006/ChronoMesh/internal/testredis"
	"github.com/pritishsharma2006/ChronoMesh/internal/worker"
	"github.com/redis/go-redis/v9"
)

// Observe actual empty PostgreSQL scans, including the initial scan. No sleeps
// or assumptions about subscription setup latency are needed to submit a job.
type observedJobs struct {
	*postgres.Jobs
	idle chan time.Time
}

func (s observedJobs) Claim(ctx context.Context, id string, n int, d time.Duration) ([]postgres.ClaimedJob, error) {
	batch, err := s.Jobs.Claim(ctx, id, n, d)
	if err == nil && len(batch) == 0 {
		select {
		case s.idle <- time.Now():
		default:
		}
	}
	return batch, err
}

func await[T any](t *testing.T, c <-chan T, limit time.Duration) T {
	t.Helper()
	select {
	case value := <-c:
		return value
	case <-time.After(limit):
		t.Fatal("missing event")
		var zero T
		return zero
	}
}

func startReceiverWorker(t *testing.T, p *pgxpool.Pool, cfg config.Config, server *httptest.Server) <-chan time.Time {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	log := slog.New(slog.DiscardHandler)
	sub, err := notify.Subscribe(ctx, cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	if cfg.RedisNotificationsEnabled {
		await(t, sub.Wakeups(), 5*time.Second)
	}
	pool, err := pgxpool.NewWithConfig(ctx, p.Config())
	if err != nil {
		t.Fatal("worker pool")
	}
	t.Cleanup(pool.Close)
	cfg.WorkerConcurrency = 1
	cfg.LeaseDuration = 30 * time.Second
	cfg.HeartbeatInterval = 10 * time.Second
	cfg.HeartbeatOperationTimeout = 2 * time.Second
	cfg.ShutdownTimeout = time.Second
	executor := worker.NewHTTPExecutor(1, []netip.AddrPort{netip.MustParseAddrPort(server.Listener.Addr().String())})
	t.Cleanup(executor.Close)
	store := observedJobs{postgres.NewJobs(pool), make(chan time.Time, 16)}
	done := make(chan struct{})
	go func() { worker.RunWithWakeups(ctx, store, executor, cfg, log, sub.Wakeups()); close(done) }()
	t.Cleanup(func() { cancel(); await(t, done, 3*time.Second) })
	return store.idle
}

func TestPostgresRedisLatency(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			p, _ := environment(t)
			cfg := testredis.Isolated(t).Config
			cfg.RedisNotificationsEnabled = enabled
			cfg.WorkerID = "latency"
			cfg.PollInterval = 3 * time.Second
			log := slog.New(slog.DiscardHandler)
			publisher, err := notify.NewPublisher(cfg, log)
			if err != nil {
				t.Fatal(err)
			}
			defer publisher.Close()
			h := NewWithPublisher(postgres.NewJobs(p), nil, time.Minute, log, publisher.Publish)
			hit := make(chan time.Time, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hit <- time.Now(); w.WriteHeader(204) }))
			t.Cleanup(server.Close)
			idle := startReceiverWorker(t, p, cfg, server)
			initial := await(t, idle, 3*time.Second)
			w := request(h, "POST", base, fmt.Sprintf(`{"name":"latency","target_url":%q}`, server.URL))
			submitted := time.Now()
			expect(t, w, 201, "")
			invoked := await(t, hit, 5*time.Second)
			t.Logf("fallback=%s, API success to receiver=%s, initial scan to receiver=%s", cfg.PollInterval, invoked.Sub(submitted), invoked.Sub(initial))
			if invoked.Before(initial.Add(cfg.PollInterval)) != enabled {
				t.Fatal("unexpected discovery trigger")
			}
			await(t, idle, 3*time.Second)
		})
	}
}

func TestPostgresRedisWorkers(t *testing.T) {
	p, _ := environment(t)
	link := testredis.Isolated(t)
	cfg := link.Config
	cfg.PollInterval = 3 * time.Second
	log := slog.New(slog.DiscardHandler)
	publisher, err := notify.NewPublisher(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()
	store := postgres.NewSchedules(p)
	h := NewWithPublisher(postgres.NewJobs(p), store, time.Minute, log, publisher.Publish)
	var mu sync.Mutex
	counts := map[string]int{}
	hits := make(chan string, 16)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-ChronoMesh-Job-ID")
		mu.Lock()
		counts[id]++
		mu.Unlock()
		hits <- id
		if r.URL.Path == "/hold" {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			case <-t.Context().Done():
				return
			}
		}
		w.WriteHeader(204)
	}))
	t.Cleanup(server.Close)
	var idle []<-chan time.Time
	for i := range 2 {
		cfg.WorkerID = fmt.Sprintf("worker-%d", i)
		c := startReceiverWorker(t, p, cfg, server)
		await(t, c, 3*time.Second)
		idle = append(idle, c)
	}
	submit := func(name, path, extra string) string {
		return read[jobResponse](t, request(h, "POST", base, fmt.Sprintf(`{"name":%q,"target_url":%q%s}`, name, server.URL+path, extra), name), 201).ID
	}
	delayed := submit("delayed", "/hold", `,"scheduled_at":"2099-01-01T00:00:00Z"`)
	schedule := read[scheduleResponse](t, request(h, "POST", "/api/v1/schedules", fmt.Sprintf(`{"name":"recurring","target_url":%q,"cron_expression":"* * * * *"}`, server.URL+"/hold")), 201)
	execSQL(t, p, "UPDATE jobs SET scheduled_at=now()-interval '1 second' WHERE id=$1", delayed)
	execSQL(t, p, "UPDATE recurring_schedules SET next_run_at=now()-interval '1 second' WHERE id=$1", schedule.ID)
	cfg.SchedulerBatchSize = 10
	cfg.RecoveryBatchSize = 10
	cfg.SchedulerPollInterval = time.Hour
	cfg.SchedulerOperationTimeout = time.Second
	pass, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	scheduler.RunWithPublisher(pass, store, cfg, log, func(ctx context.Context) { publisher.Publish(ctx); stop() })
	first, second := await(t, hits, 2*time.Second), await(t, hits, 2*time.Second)
	if first == second || first != delayed && second != delayed {
		t.Fatal("missing or duplicate materialization")
	}
	var owners int
	if err := p.QueryRow(t.Context(), "SELECT count(distinct worker_id) FROM jobs WHERE status='running'").Scan(&owners); err != nil || owners != 2 {
		t.Fatal("expected two simultaneous owners")
	}
	for range 20 {
		publisher.Publish(t.Context())
	}
	link.SetOnline(false)
	close(release)
	for _, c := range idle {
		await(t, c, 2*time.Second)
	}
	// Both active HTTP operations completed with Redis disconnected.
	// No publisher or subscriber can reach Redis for this submission.
	missed := submit("missed", "/ok", "")
	expect(t, request(h, "POST", base, fmt.Sprintf(`{"name":"missed","target_url":%q}`, server.URL+"/ok"), "missed"), 200, "")
	if await(t, hits, 5*time.Second) != missed {
		t.Fatal("missed polling fallback")
	}
	link.SetOnline(true)
	opt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		t.Fatal("observer URL")
	}
	observer := redis.NewClient(opt)
	defer observer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	for {
		n, err := observer.PubSubNumSub(ctx, cfg.RedisNotificationChannel).Result()
		if err != nil || ctx.Err() != nil {
			t.Fatal("subscriber recovery failed")
		}
		if n[cfg.RedisNotificationChannel] == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	restored := submit("restored", "/ok", "")
	if await(t, hits, 2*time.Second) != restored {
		t.Fatal("no post-outage delivery")
	}
	var completed int
	for completed < 4 {
		err := p.QueryRow(ctx, `SELECT count(*) FROM jobs j JOIN job_attempts a ON j.id=a.job_id
 WHERE j.status='succeeded' AND a.status='succeeded' AND a.http_status=204 AND j.attempt_count=1
 AND a.attempt_number=1 AND j.completed_at=a.completed_at AND j.claim_token IS NULL`).Scan(&completed)
		if err != nil {
			t.Fatal("missing durable completion")
		}
		if completed < 4 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(counts) != 4 {
		t.Fatal("wrong number of executions")
	}
	for _, n := range counts {
		if n != 1 {
			t.Fatal("job executed twice")
		}
	}
}
