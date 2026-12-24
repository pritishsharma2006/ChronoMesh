package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/notify"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testredis"
	"github.com/redis/go-redis/v9"
)

func failedSource(t *testing.T, p *pgxpool.Pool, h http.Handler, target, name string) string {
	t.Helper()
	j := read[jobResponse](t, request(h, "POST", base, fmt.Sprintf(`{"name":%q,"target_url":%q}`, name, target), name), 201)
	r := postgres.NewJobs(p)
	claims, err := r.Claim(t.Context(), "original", 1, time.Minute)
	if err != nil || len(claims) != 1 || claims[0].JobID != j.ID {
		t.Fatal("claim", err)
	}
	if err = r.Complete(t.Context(), claims[0], job.ExecutionResult{HTTPStatus: 400, Failure: job.HTTPStatus}); err != nil {
		t.Fatal(err)
	}
	return j.ID
}

func TestPostgresReplayConcurrent(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(fmt.Sprintf("conflict=%t", conflict), func(t *testing.T) {
			p, handlers := environment(t)
			one := failedSource(t, p, handlers[0], "https://example.org", "one")
			two := failedSource(t, p, handlers[1], "https://example.org", "two")
			const n = 16
			var results [n]*httptest.ResponseRecorder
			var sources [n]string
			gate := make(chan struct{})
			var ready, done sync.WaitGroup
			ready.Add(n)
			for i := range n {
				sources[i] = one
				if conflict && i >= n/2 {
					sources[i] = two
				}
				done.Go(func() {
					ready.Done()
					<-gate
					results[i] = request(handlers[i%2], "POST", deadBase+"/"+sources[i]+"/replay", "{}", "one")
				})
			}
			ready.Wait()
			close(gate)
			done.Wait()
			var winner, child string
			var mappings, children int
			if err := p.QueryRow(t.Context(), `SELECT j.replayed_from_job_id::text,j.id::text,
 (SELECT count(*) FROM replay_requests),(SELECT count(*) FROM jobs WHERE replayed_from_job_id IS NOT NULL)
 FROM jobs j JOIN replay_requests r ON r.replay_job_id=j.id WHERE r.replay_key='one'`).Scan(&winner, &child, &mappings, &children); err != nil {
				t.Fatal(err)
			}
			if mappings != 1 || children != 1 {
				t.Fatal("duplicate replay")
			}
			created, existing, conflicts := 0, 0, 0
			for i, w := range results {
				if sources[i] != winner {
					expect(t, w, 409, "idempotency_conflict")
					conflicts++
					continue
				}
				if w.Code == 201 {
					created++
				} else {
					expect(t, w, 200, "")
					existing++
				}
				j := read[jobResponse](t, w, w.Code)
				if j.ID != child || j.ReplayedFromJobID == nil || *j.ReplayedFromJobID != winner {
					t.Fatal("divergent job")
				}
			}
			if created != 1 || conflict && conflicts != 8 || !conflict && conflicts != 0 {
				t.Fatal("invalid winner count")
			}
			t.Logf("201=%d 200=%d 409=%d children=%d mappings=%d", created, existing, conflicts, children, mappings)
		})
	}
}

func TestPostgresReplayAPI(t *testing.T) {
	p, handlers := environment(t)
	h := handlers[0]
	source := failedSource(t, p, h, "https://example.org", "original")
	path := deadBase + "/" + source
	j := read[jobResponse](t, request(h, "GET", path, ""), 200)
	if j.Status != job.DeadLetter || j.LastError == nil || *j.LastError != "http_status" || j.CompletedAt == nil || j.ReplayedFromJobID != nil {
		t.Fatal("source detail")
	}
	child := read[jobResponse](t, request(h, "POST", path+"/replay", "", "original"), 201)
	expect(t, request(h, "GET", deadBase+"/"+child.ID, ""), 404, "not_found")
	expect(t, request(h, "POST", deadBase+"/"+child.ID+"/replay", "", "other"), 409, "conflict")
	expect(t, request(h, "GET", deadBase+"/"+uuid, ""), 404, "not_found")
	expect(t, request(h, "POST", deadBase+"/"+uuid+"/replay", "", "unused"), 404, "not_found")
	w := request(h, "GET", deadBase+"?limit=1&offset=0", "")
	list := read[jobList](t, w, 200)
	if len(list.Jobs) != 1 || list.Jobs[0].ID != source || list.HasMore || strings.Contains(w.Body.String(), "payload") {
		t.Fatal("dead-letter list")
	}
	pending := read[jobList](t, request(h, "GET", base+"?status=pending", ""), 200)
	if *pending.Jobs[0].ReplayedFromJobID != source {
		t.Fatal("summary lineage")
	}
	read[jobResponse](t, request(h, "POST", base+"/"+child.ID+"/cancel", ""), 200)
	again := read[jobResponse](t, request(handlers[1], "POST", path+"/replay", "{}", "original"), 200)
	if again.ID != child.ID || again.Status != job.Cancelled || *again.ReplayedFromJobID != source {
		t.Fatal("current replay state")
	}
}

func TestPostgresRedisReplay(t *testing.T) {
	p, handlers := environment(t)
	link := testredis.Isolated(t)
	cfg := link.Config
	cfg.WorkerID = "replay"
	cfg.PollInterval = 250 * time.Millisecond
	log := slog.New(slog.DiscardHandler)
	pub, err := notify.NewPublisher(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	h := NewWithPublisher(postgres.NewJobs(p), postgres.NewSchedules(p), time.Minute, log, pub.Publish)
	hits := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits <- r.Header.Get("X-ChronoMesh-Job-ID")
		w.WriteHeader(204)
	}))
	t.Cleanup(server.Close)
	source := failedSource(t, p, handlers[0], server.URL, "source")
	path := deadBase + "/" + source + "/replay"
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		t.Fatal("observer configuration")
	}
	client := redis.NewClient(opts)
	defer client.Close()
	sub := client.Subscribe(ctx, cfg.RedisNotificationChannel)
	defer sub.Close()
	if _, err = sub.Receive(ctx); err != nil {
		t.Fatal("subscription")
	}
	first := read[jobResponse](t, request(h, "POST", path, "", "new"), 201)
	m, err := sub.ReceiveMessage(ctx)
	if err != nil || m.Payload != `{"version":1,"type":"jobs_available"}` {
		t.Fatal("missing replay publication")
	}
	read[jobResponse](t, request(h, "POST", path, "{}", "new"), 200)
	expect(t, request(h, "POST", deadBase+"/"+first.ID+"/replay", "", "invalid"), 409, "conflict")
	if _, err = p.Exec(ctx, `CREATE FUNCTION abort_replay() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private'; END $$;
 CREATE TRIGGER fail BEFORE INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION abort_replay()`); err != nil {
		t.Fatal(err)
	}
	expect(t, request(h, "POST", path, "", "rollback"), 500, "internal_error")
	if _, err = p.Exec(ctx, "DROP TRIGGER fail ON jobs"); err != nil {
		t.Fatal(err)
	}
	// A marker on the same channel bounds the observation without a sleep.
	if err = client.Publish(ctx, cfg.RedisNotificationChannel, "marker").Err(); err != nil {
		t.Fatal(err)
	}
	m, err = sub.ReceiveMessage(ctx)
	if err != nil || m.Payload != "marker" {
		t.Fatal("duplicate or failed replay published")
	}
	idle := startReceiverWorker(t, p, cfg, server)
	if await(t, hits, 3*time.Second) != first.ID {
		t.Fatal("first replay")
	}
	await(t, idle, 3*time.Second)
	link.SetOnline(false)
	second := read[jobResponse](t, request(h, "POST", path, "", "outage"), 201)
	if second.ID == first.ID || await(t, hits, 4*time.Second) != second.ID {
		t.Fatal("offline polling")
	}
	for {
		await(t, idle, 3*time.Second)
		current, err := postgres.NewJobs(p).Get(ctx, second.ID)
		if err != nil {
			t.Fatal(err)
		}
		if current.Status == job.Succeeded {
			break
		}
	}
	link.SetOnline(true)
	for {
		n, err := client.PubSubNumSub(ctx, cfg.RedisNotificationChannel).Result()
		if err != nil || ctx.Err() != nil {
			t.Fatal("reconnection")
		}
		if n[cfg.RedisNotificationChannel] > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	again := read[jobResponse](t, request(h, "POST", path, "", "outage"), 200)
	var jobs, mappings int
	if err = p.QueryRow(ctx, "SELECT count(*),(SELECT count(*) FROM replay_requests) FROM jobs WHERE status='succeeded' AND replayed_from_job_id=$1", source).Scan(&jobs, &mappings); err != nil {
		t.Fatal(err)
	}
	if jobs != 2 || mappings != 2 || again.ID != second.ID || again.Status != job.Succeeded || len(hits) != 0 {
		t.Fatal("duplicate or incomplete delivery")
	}
}
