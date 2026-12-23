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

// Model the loss of the first worker after Claim, without persisting a result.
func TestPostgresRedisCrashRecovery(t *testing.T) {
	for _, online := range []bool{true, false} {
		t.Run(fmt.Sprintf("redis=%t", online), func(t *testing.T) {
			p, handlers := environment(t)
			h := handlers[0]
			link := testredis.Isolated(t)
			cfg := link.Config
			cfg.SchedulerBatchSize, cfg.RecoveryBatchSize = 1, 1
			cfg.SchedulerPollInterval, cfg.SchedulerOperationTimeout = time.Hour, time.Second
			cfg.PollInterval = 300 * time.Millisecond
			cfg.WorkerID = "replacement"
			log := slog.New(slog.DiscardHandler)
			pub, err := notify.NewPublisher(cfg, log)
			if err != nil {
				t.Fatal(err)
			}
			defer pub.Close()
			hits := make(chan string, 2)
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits <- r.Header.Get("X-ChronoMesh-Job-ID")
				select {
				case <-release:
				case <-r.Context().Done():
				case <-t.Context().Done():
				}
				w.WriteHeader(204)
			}))
			t.Cleanup(server.Close)
			ctx := t.Context()
			id := read[jobResponse](t, request(h, "POST", base, fmt.Sprintf(`{"name":"recover","target_url":%q}`, server.URL), "stable"), 201).ID
			jobs := postgres.NewJobs(p)
			claims, err := jobs.Claim(ctx, "lost", 1, time.Minute)
			if err != nil || len(claims) != 1 {
				t.Fatal(err)
			}
			old := claims[0]
			idle := startReceiverWorker(t, p, cfg, server)
			await(t, idle, 3*time.Second)
			if !online {
				link.SetOnline(false)
			}
			execSQL(t, p, "UPDATE jobs SET lease_expires_at=now() WHERE id=$1", id)
			pass, stop := context.WithTimeout(ctx, 3*time.Second)
			defer stop()
			published := 0
			scheduler.RunWithPublisher(pass, postgres.NewSchedules(p), cfg, log, func(ctx context.Context) {
				published++
				pub.Publish(ctx)
				stop()
			})
			if published != 1 || await(t, hits, 3*time.Second) != id {
				t.Fatal("missing recovery")
			}
			if _, err = jobs.RenewLease(ctx, old, time.Minute); err != postgres.ErrOwnershipLost {
				t.Fatal(err)
			}
			if err = jobs.Complete(ctx, old, job.ExecutionResult{HTTPStatus: 201}); err != postgres.ErrOwnershipLost {
				t.Fatal(err)
			}
			close(release)
			path := base + "/" + id
			get := func(uri string) *httptest.ResponseRecorder {
				w := request(h, "GET", uri, "")
				for _, secret := range []string{old.ClaimToken, "claim_token", "submission_identity"} {
					if strings.Contains(w.Body.String(), secret) {
						t.Fatal("internal ownership exposed")
					}
				}
				return w
			}
			for deadline := time.Now().Add(3 * time.Second); ; {
				j := read[jobResponse](t, get(path), 200)
				if j.Status == job.Succeeded && j.AttemptCount == 2 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("replacement failed")
				}
				await(t, idle, 3*time.Second)
			}
			list := read[jobList](t, get(base+"?status=succeeded"), 200)
			if len(list.Jobs) != 1 || list.Jobs[0].ID != id {
				t.Fatal("status filter")
			}
			for i, status := range []job.AttemptStatus{job.AttemptAbandoned, job.AttemptSucceeded} {
				page := read[attemptList](t, get(fmt.Sprintf("%s/attempts?limit=1&offset=%d", path, i)), 200)
				if len(page.Attempts) != 1 || page.HasMore != (i == 0) || page.Attempts[0].Number != int32(i+1) || page.Attempts[0].Status != status {
					t.Fatal("history")
				}
			}
			if len(hits) != 0 {
				t.Fatal("extra replacement")
			}
		})
	}
}
