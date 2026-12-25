package worker

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

func TestTransportFailureClassification(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/reset" {
			c, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			if err = c.(*net.TCPConn).SetLinger(0); err != nil {
				t.Error(err)
			}
			return
		}
		code, err := strconv.Atoi(r.URL.Path[1:])
		if err != nil {
			t.Error(err)
			return
		}
		w.WriteHeader(code)
	}))
	e := localHTTP(t, server)
	c := testClaim()
	for _, code := range []int{204, 301, 400, 408, 425, 429, 500, 501, 502, 503, 504, 505} {
		c.TargetURL = server.URL + "/" + strconv.Itoa(code)
		got := e.Execute(t.Context(), c)
		retry := code == 408 || code == 425 || code == 429 || code == 500 || code == 502 || code == 503 || code == 504
		if got.HTTPStatus != code || got.Retryable() != retry || (got.Failure == job.HTTPStatus) != (code != 204) {
			t.Fatal("wrong wire classification", code, got.Failure)
		}
	}
	c.TargetURL = server.URL + "/reset"
	if r := e.Execute(t.Context(), c); r.Failure != job.Connection || !r.Retryable() {
		t.Fatal("reset", r.Failure)
	}
	// Inject a resolver failure without querying public DNS.
	d := destinations{lookup: func(context.Context, string, string) ([]netip.Addr, error) {
		return nil, errors.New("private resolver detail")
	}}
	dns := NewHTTPExecutor(1, nil)
	defer dns.Close()
	dns.client.Transport.(*http.Transport).DialContext = d.dialContext
	c.TargetURL = "https://example.invalid"
	if r := dns.Execute(t.Context(), c); r.Failure != job.DNS || !r.Retryable() || r.Response != "" {
		t.Fatal("DNS classification")
	}
}

func TestCommittedUndispatchedClaim(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	p, err := postgres.Open(ctx, testdb.Isolated(t, ctx), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err = postgres.Migrate(ctx, p); err != nil {
		t.Fatal(err)
	}
	r := postgres.NewJobs(p)
	j, _, err := r.Submit(ctx, postgres.Submission{Task: testClaim().Task})
	if err != nil {
		t.Fatal(err)
	}
	claims, err := r.Claim(ctx, "crashed", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatal("claim", err)
	}
	// Simulate dropping a committed batch before dispatch. No execution occurs.
	if _, err = p.Exec(ctx, "UPDATE jobs SET lease_expires_at=now() WHERE id=$1", j.ID); err != nil {
		t.Fatal(err)
	}
	counts, err := postgres.NewSchedules(p).RecoverExpiredJobs(ctx, 1)
	if err != nil || counts.Pending != 1 || counts.Abandoned != 1 {
		t.Fatal(counts, err)
	}
	next, err := r.Claim(ctx, "replacement", 1, time.Minute)
	if err != nil || len(next) != 1 || next[0].ClaimToken == claims[0].ClaimToken || next[0].AttemptNumber != 2 {
		t.Fatal("replacement")
	}
	if err = r.Complete(ctx, claims[0], job.ExecutionResult{HTTPStatus: 200}); err != postgres.ErrOwnershipLost {
		t.Fatal("stale claim", err)
	}
	// A real committed claim racing cancellation must never invoke the executor.
	stop()
	process(ctx, t.Context(), t.Context(), r, execFunc(func(context.Context, postgres.ClaimedJob) job.ExecutionResult {
		t.Error("HTTP after shutdown")
		return job.ExecutionResult{HTTPStatus: 204}
	}), next[0], time.Now(), workerConfig(), slog.New(slog.DiscardHandler))
	value, err := r.Get(t.Context(), j.ID)
	if err != nil || value.Status != job.RetryWait || value.LastError == nil || *value.LastError != string(job.Interrupted) {
		t.Fatal("interruption not recorded", err)
	}
}
