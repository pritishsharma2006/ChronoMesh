package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/notify"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
	"github.com/pritishsharma2006/ChronoMesh/internal/testredis"
)

func TestPostgresRedisRetry(t *testing.T) {
	for _, online := range []bool{true, false} {
		t.Run(fmt.Sprintf("online=%t", online), func(t *testing.T) {
			p, handlers := environment(t)
			h := handlers[0]
			link := testredis.Isolated(t)
			cfg := link.Config
			cfg.WorkerID = "retry-worker"
			cfg.PollInterval = 100 * time.Millisecond
			cfg.SchedulerBatchSize, cfg.RecoveryBatchSize = 10, 10
			cfg.SchedulerPollInterval, cfg.SchedulerOperationTimeout = 25*time.Millisecond, time.Second
			log := slog.New(slog.DiscardHandler)
			pub, err := notify.NewPublisher(cfg, log)
			if err != nil {
				t.Fatal(err)
			}
			defer pub.Close()
			hits := make(chan string, 20)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := r.Header.Get("X-ChronoMesh-Attempt")
				hits <- r.Header.Get("X-ChronoMesh-Job-ID") + "/" + n
				switch {
				case r.URL.Path == "/permanent":
					w.WriteHeader(400)
				case r.URL.Path == "/temporary" && n == "3":
					w.WriteHeader(200)
				default:
					w.WriteHeader(503)
				}
			}))
			t.Cleanup(server.Close)
			startReceiverWorker(t, p, cfg, server)
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			submit := func(name string) string {
				body := fmt.Sprintf(`{"name":%q,"target_url":%q,"initial_backoff_ms":100,"max_backoff_ms":150,"max_attempts":3}`, name, server.URL+"/"+name)
				return read[jobResponse](t, request(h, "POST", base, body, name), 201).ID
			}
			wait := func(id string, status job.JobStatus) jobResponse {
				t.Helper()
				for ctx.Err() == nil {
					j := read[jobResponse](t, request(h, "GET", base+"/"+id, ""), 200)
					if j.Status == status {
						return j
					}
					time.Sleep(10 * time.Millisecond)
				}
				t.Fatalf("missing %s", status)
				return jobResponse{}
			}
			cancelled := submit("cancel")
			wait(cancelled, job.RetryWait)
			list := read[jobList](t, request(h, "GET", base+"?status=retry_wait", ""), 200)
			if len(list.Jobs) != 1 || list.Jobs[0].ID != cancelled {
				t.Fatal("retry_wait filter")
			}
			read[jobResponse](t, request(h, "POST", base+"/"+cancelled+"/cancel", ""), 200)
			permanent := submit("permanent")
			wait(permanent, job.DeadLetter)
			success, exhausted := submit("temporary"), submit("exhausted")
			if !online {
				link.SetOnline(false)
			}
			// Start a fresh scheduler for each promotion and inspect both persisted
			// timestamps before it can advance either job.
			for n := 1; n <= 2; n++ {
				due := map[string]time.Time{}
				for _, id := range []string{success, exhausted} {
					j := wait(id, job.RetryWait)
					if int(j.AttemptCount) != n || j.CompletedAt != nil {
						t.Fatal("waiting state")
					}
					due[id] = j.ScheduledAt
				}
				for {
					var ready bool
					if err := p.QueryRow(ctx, "SELECT max(scheduled_at)<=clock_timestamp() FROM jobs WHERE status='retry_wait'").Scan(&ready); err != nil {
						t.Fatal(err)
					}
					if ready {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				var promoted bool
				pass, stop := context.WithCancel(ctx)
				scheduler.RunWithPublisher(pass, postgres.NewSchedules(p), cfg, log, func(op context.Context) {
					pub.Publish(op)
					promoted = true
					stop()
				})
				stop()
				if !promoted {
					t.Fatal("no notification")
				}
				for _, id := range []string{success, exhausted} {
					for ctx.Err() == nil {
						resp := request(h, "GET", base+"/"+id+"/attempts", "")
						if strings.Contains(resp.Body.String(), "claim_token") || strings.Contains(resp.Body.String(), "submission_identity") {
							t.Fatal("credentials")
						}
						page := read[attemptList](t, resp, 200)
						if len(page.Attempts) == n+1 {
							a, b := page.Attempts[n-1], page.Attempts[n]
							if a.CompletedAt == nil {
								t.Fatal("missing failure timestamp")
							}
							delay := due[id].Sub(*a.CompletedAt)
							capMS := min(100*n, 150)
							if a.Status != job.AttemptFailed || a.HTTPStatus == nil || *a.HTTPStatus != 503 || int(b.Number) != n+1 || b.StartedAt.Before(due[id]) || delay < time.Duration(capMS/2)*time.Millisecond || delay > time.Duration(capMS)*time.Millisecond {
								t.Fatal("invalid timing or history")
							}
							break
						}
						time.Sleep(10 * time.Millisecond)
					}
				}
			}
			expected := map[string]int{success: 3, exhausted: 3, cancelled: 1, permanent: 1}
			for id, status := range map[string]job.JobStatus{success: job.Succeeded, exhausted: job.DeadLetter, cancelled: job.Cancelled, permanent: job.DeadLetter} {
				j := wait(id, status)
				if int(j.AttemptCount) != expected[id] {
					t.Fatal("attempt budget")
				}
			}
			seen := map[string]int{}
			for len(hits) > 0 {
				seen[<-hits]++
			}
			for id, count := range expected {
				for n := 1; n <= count; n++ {
					if seen[fmt.Sprintf("%s/%d", id, n)] != 1 {
						t.Fatal("missing or repeated invocation")
					}
				}
			}
			if len(seen) != 8 {
				t.Fatal("extra request")
			}
		})
	}
}
