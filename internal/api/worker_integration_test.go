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
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/worker"
)

func TestPostgresWorkerEndToEnd(t *testing.T) {
	p, handlers := environment(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var mu sync.Mutex
	seen := make(map[string]int)
	entered := make(chan struct{}, 8)
	release := make(chan struct{})
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-ChronoMesh-Job-ID")
		mu.Lock()
		seen[id]++
		mu.Unlock()
		switch r.URL.Path {
		case "/batch":
			select {
			case entered <- struct{}{}:
			case <-ctx.Done():
				return
			}
			select {
			case <-release:
			case <-ctx.Done():
				return
			}
		case "/timeout":
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		case "/failure":
			w.WriteHeader(503)
		}
		fmt.Fprint(w, "controlled result")
	}))
	defer service.Close()
	h := handlers[0]
	submit := func(name, path, fields string) jobResponse {
		body := fmt.Sprintf(`{"name":%q,"target_url":%q%s}`, name, service.URL+path, fields)
		return read[jobResponse](t, request(h, "POST", base, body, name), 201)
	}
	for i := range 4 {
		submit(fmt.Sprintf("batch%d", i), "/batch", `,"priority":99`)
	}
	immediate := submit("immediate", "/ok", "")
	delayed := submit("delayed", "/ok", `,"scheduled_at":"2099-01-01T00:00:00Z"`)
	submit("failure", "/failure", `,"max_attempts":1`)
	submit("timeout", "/timeout", `,"timeout_ms":300,"max_attempts":1`)
	schedule := read[scheduleResponse](t, request(h, "POST", "/api/v1/schedules", fmt.Sprintf(`{"name":"recurring","target_url":%q,"cron_expression":"* * * * *"}`, service.URL+"/ok")), 201)
	if delayed.Status != job.Scheduled || immediate.Status != job.Pending {
		t.Fatal("submission")
	}
	// Move only the due times so the test never waits for a cron minute.
	execSQL(t, p, "UPDATE jobs SET scheduled_at=now()-interval '1 second' WHERE id=$1", delayed.ID)
	execSQL(t, p, "UPDATE recurring_schedules SET next_run_at=now()-interval '1 second' WHERE id=$1", schedule.ID)
	schedules := postgres.NewSchedules(p)
	if n, err := schedules.PromoteDue(ctx, 10); err != nil || n != 1 {
		t.Fatal("promotion")
	}
	if result, err := schedules.MaterializeDue(ctx, 10); err != nil || result.Created != 1 {
		t.Fatal("materialization")
	}
	var wg sync.WaitGroup
	for i := range 2 {
		pool, err := pgxpool.NewWithConfig(ctx, p.Config())
		if err != nil {
			t.Fatal("second pool")
		}
		t.Cleanup(pool.Close)
		cfg := config.Config{WorkerID: fmt.Sprintf("worker-%d", i), HeartbeatInterval: 10 * time.Second, HeartbeatOperationTimeout: 2 * time.Second, WorkerConcurrency: 2, PollInterval: 20 * time.Millisecond, LeaseDuration: 30 * time.Second, ShutdownTimeout: time.Second}
		exec := worker.NewHTTPExecutor(2, []netip.AddrPort{netip.MustParseAddrPort(service.Listener.Addr().String())})
		t.Cleanup(exec.Close)
		wg.Go(func() { worker.Run(ctx, postgres.NewJobs(pool), exec, cfg, slog.New(slog.DiscardHandler)) })
	}
	defer func() { cancel(); wg.Wait() }()
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("expected four concurrent requests")
		}
	}
	var owners int
	if err := p.QueryRow(ctx, "SELECT count(distinct worker_id) FROM jobs WHERE status='running'").Scan(&owners); err != nil || owners != 2 {
		t.Fatal("expected independent owners")
	}
	close(release)
	for {
		var finished int
		if err := p.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE completed_at IS NOT NULL").Scan(&finished); err != nil {
			t.Fatal("completion timeout")
		}
		if finished == 9 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	wg.Wait()
	list := read[jobList](t, request(handlers[1], "GET", base, ""), 200)
	mu.Lock()
	defer mu.Unlock()
	if len(list.Jobs) != 9 || len(seen) != 9 {
		t.Fatal("incorrect job count")
	}
	for _, item := range list.Jobs {
		path := base + "/" + item.ID
		j := read[jobResponse](t, request(h, "GET", path, ""), 200)
		page := read[attemptList](t, request(h, "GET", path+"/attempts", ""), 200)
		if j.AttemptCount != 1 || len(page.Attempts) != 1 || seen[j.ID] != 1 {
			t.Fatal("missing or duplicate execution")
		}
		a := page.Attempts[0]
		if j.CompletedAt == nil || a.CompletedAt == nil || !j.CompletedAt.Equal(*a.CompletedAt) {
			t.Fatal("wrong completion time")
		}
		if j.Name == "failure" || j.Name == "timeout" {
			want := "http_status"
			if j.Name == "timeout" {
				want = "timeout"
			} else if a.HTTPStatus == nil || *a.HTTPStatus != 503 || a.Response == nil || *a.Response != "controlled result" {
				t.Fatal("HTTP failure details")
			}
			if j.Status != job.DeadLetter || a.Status != job.AttemptFailed || a.Error == nil || *a.Error != want || j.LastError == nil || *j.LastError != want {
				t.Fatal("failure result")
			}
		} else if j.Status != job.Succeeded || a.Status != job.AttemptSucceeded || a.HTTPStatus == nil || *a.HTTPStatus != 200 || a.Response == nil || *a.Response != "controlled result" {
			t.Fatal("success result")
		}
		if j.Name == "recurring" && (j.ScheduleID == nil || *j.ScheduleID != schedule.ID || j.OccurrenceAt == nil || !j.ScheduledAt.Equal(*j.OccurrenceAt)) {
			t.Fatal("lost occurrence identity")
		}
		expect(t, request(h, "POST", path+"/cancel", ""), 409, "conflict")
	}
	replay := read[jobResponse](t, request(h, "POST", base, fmt.Sprintf(`{"name":"immediate","target_url":%q}`, service.URL+"/ok"), "immediate"), 200)
	if replay.ID != immediate.ID || replay.Status != job.Succeeded {
		t.Fatal("lost submission identity")
	}
	t.Log("two independent worker pools, four simultaneous requests, nine jobs and nine individual executions")
}
