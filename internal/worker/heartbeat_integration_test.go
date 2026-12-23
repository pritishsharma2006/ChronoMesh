package worker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/notify"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
	"github.com/pritishsharma2006/ChronoMesh/internal/testredis"
)

func TestPostgresHeartbeatHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dsn := testdb.Isolated(t, ctx)
	db, err := postgres.Open(ctx, dsn, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := postgres.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	link := testredis.Isolated(t)
	cfg := link.Config
	cfg.LeaseDuration = 1500 * time.Millisecond
	cfg.HeartbeatInterval = 300 * time.Millisecond
	cfg.HeartbeatOperationTimeout = 400 * time.Millisecond
	cfg.PollInterval = 100 * time.Millisecond
	cfg.WorkerConcurrency = 1
	cfg.ShutdownTimeout = time.Second
	started := make(chan string, 8)
	stopped := make(chan string, 8)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		id := r.Header.Get("X-ChronoMesh-Job-ID")
		started <- id
		if r.URL.Path == "/long" {
			select {
			case <-release:
				w.WriteHeader(204)
			case <-ctx.Done():
			}
		} else {
			select {
			case <-r.Context().Done():
				stopped <- id
			case <-ctx.Done():
			}
		}
	}))
	defer server.Close()
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	log := slog.New(slog.DiscardHandler)
	for i := range 2 {
		settings := cfg
		settings.WorkerID = fmt.Sprintf("owner-%d", i)
		pool, err := postgres.Open(ctx, dsn, 2)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		sub, err := notify.Subscribe(ctx, settings, log)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sub.Close)
		select {
		case <-sub.Wakeups():
		case <-ctx.Done():
			t.Fatal("subscription")
		}
		e := NewHTTPExecutor(1, []netip.AddrPort{netip.MustParseAddrPort(server.Listener.Addr().String())})
		t.Cleanup(e.Close)
		wg.Go(func() { RunWithWakeups(ctx, postgres.NewJobs(pool), e, settings, log, sub.Wakeups()) })
	}
	jobs := postgres.NewJobs(db)
	submit := func(path string, ms int64) string {
		c := testClaim()
		c.TargetURL = server.URL + path
		c.TimeoutMS = ms
		j, _, err := jobs.Submit(ctx, postgres.Submission{Task: c.Task})
		if err != nil {
			t.Fatal(err)
		}
		return j.ID
	}
	receive := func(ch chan string) string {
		select {
		case id := <-ch:
			return id
		case <-ctx.Done():
			t.Fatal("missing receiver event")
			return ""
		}
	}
	get := func(id string) job.Job {
		j, err := jobs.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	history := func(id string) job.JobAttempt {
		page, err := jobs.Attempts(ctx, id, 10, 0)
		if err != nil || len(page.Attempts) != 1 {
			t.Fatal("attempt count")
		}
		return page.Attempts[0]
	}
	waitState := func(id string, status job.JobStatus) job.Job {
		for {
			j := get(id)
			if j.Status == status {
				return j
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	submit("/long", 10000)
	submit("/long", 10000)
	a, b := receive(started), receive(started)
	first, second := get(a), get(b)
	if a == b || *first.WorkerID == *second.WorkerID {
		t.Fatal("not distributed")
	}
	link.SetOnline(false)
	for _, original := range []job.Job{first, second} {
		previous := *original.LeaseExpiresAt
		extensions := 0
		for {
			current := get(original.ID)
			if current.Status != job.Running || *current.ClaimToken != *original.ClaimToken || *current.WorkerID != *original.WorkerID {
				t.Fatal("changed ownership")
			}
			if current.LeaseExpiresAt.After(previous) {
				extensions++
				previous = *current.LeaseExpiresAt
			}
			if current.UpdatedAt.After(original.LeaseExpiresAt.Add(600 * time.Millisecond)) {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
		if original.ID == a && extensions < 3 {
			t.Fatal("missing renewals")
		}
	}
	close(release)
	for _, id := range []string{a, b} {
		j := waitState(id, job.Succeeded)
		h := history(id)
		if j.LeaseExpiresAt != nil || j.ClaimToken != nil || j.WorkerID != nil || j.AttemptCount != 1 || h.Status != job.AttemptSucceeded || h.CompletedAt.Sub(h.StartedAt) <= cfg.LeaseDuration {
			t.Fatal("long job completion")
		}
	}
	timed := submit("/timeout", 2400)
	stale := submit("/stale", 10000)
	if receive(started) == receive(started) {
		t.Fatal("duplicate execution")
	}
	current := get(stale)
	h := history(stale)
	if _, err := db.Exec(ctx, "UPDATE jobs SET lease_expires_at=clock_timestamp() WHERE id=$1", stale); err != nil {
		t.Fatal("expiry")
	}
	if receive(stopped) != stale {
		t.Fatal("stale HTTP request not cancelled promptly")
	}
	claim := postgres.ClaimedJob{JobID: stale, WorkerID: *current.WorkerID, ClaimToken: *current.ClaimToken, AttemptID: h.ID, AttemptNumber: 1}
	if jobs.Complete(ctx, claim, job.ExecutionResult{HTTPStatus: 200}) != postgres.ErrOwnershipLost {
		t.Fatal("stale result")
	}
	if receive(stopped) != timed {
		t.Fatal("timeout cancellation")
	}
	failed := waitState(timed, job.DeadLetter)
	if failed.LastError == nil || *failed.LastError != "timeout" || history(timed).Status != job.AttemptFailed {
		t.Fatal("timeout")
	}
	cancel()
	wg.Wait()
	if len(started) != 0 {
		t.Fatal("re-execution")
	}
	var valid bool
	if err := db.QueryRow(t.Context(), `SELECT j.status='running' AND a.status='running' AND j.attempt_count=1 AND j.lease_expires_at<=clock_timestamp() FROM jobs j JOIN job_attempts a ON j.id=a.job_id WHERE j.id=$1`, stale).Scan(&valid); err != nil || !valid {
		t.Fatal("stale state")
	}
}
