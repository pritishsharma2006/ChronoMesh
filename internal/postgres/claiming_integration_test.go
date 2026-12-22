package postgres

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

func databaseTime(t *testing.T, p *pgxpool.Pool) time.Time {
	t.Helper()
	var now time.Time
	must(t, p.QueryRow(t.Context(), "SELECT clock_timestamp()").Scan(&now))
	return now
}

func claimBatch(t *testing.T, ctx context.Context, r *Jobs, n int, lease time.Duration) []ClaimedJob {
	t.Helper()
	got, err := r.Claim(ctx, "worker", n, lease)
	if err != nil || got == nil || len(got) > n {
		t.Fatalf("claim returned %d jobs, error %v", len(got), err)
	}
	return got
}

func TestPostgresClaim(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r := NewJobs(p)
	if len(claimBatch(t, ctx, r, 1, time.Second)) != 0 {
		t.Fatal("expected empty database")
	}
	for i, lease := range []time.Duration{time.Millisecond, 30567 * time.Millisecond, 24 * time.Hour} {
		key := fmt.Sprintf("submission-%d", i)
		in := Submission{Task: example().Task, IdempotencyKey: &key}
		j, created, err := r.Submit(ctx, in)
		must(t, err)
		if !created {
			t.Fatal("missing submission")
		}
		before := databaseTime(t, p)
		got := claimBatch(t, ctx, r, 1, lease)
		after := databaseTime(t, p)
		if len(got) != 1 {
			t.Fatal("missing claim")
		}
		c := got[0]
		if c.JobID != j.ID || !reflect.DeepEqual(c.Task, j.Task) || !c.ScheduledAt.Equal(j.ScheduledAt) || !c.CreatedAt.Equal(j.CreatedAt) ||
			c.AttemptNumber != 1 || c.WorkerID != "worker" || !ValidID(c.ClaimToken) || !ValidID(c.AttemptID) ||
			c.StartedAt.Before(before) || c.StartedAt.After(after) || c.LeaseExpiresAt.Sub(c.StartedAt) != lease {
			t.Fatal("invalid task, ownership or database timestamps")
		}
		// A replay must still match the original submission identity.
		current, created, err := r.Submit(ctx, in)
		must(t, err)
		if created || current.ID != j.ID || current.Status != job.Running || current.AttemptCount != 1 ||
			current.WorkerID == nil || *current.WorkerID != c.WorkerID || current.ClaimToken == nil || *current.ClaimToken != c.ClaimToken ||
			current.LeaseExpiresAt == nil || !current.LeaseExpiresAt.Equal(c.LeaseExpiresAt) || !current.UpdatedAt.Equal(c.StartedAt) ||
			current.CompletedAt != nil || !reflect.DeepEqual(current.Task, j.Task) || !current.ScheduledAt.Equal(j.ScheduledAt) {
			t.Fatal("stored job differs from claim")
		}
		page, err := r.Attempts(ctx, j.ID, 1, 0)
		must(t, err)
		want := job.JobAttempt{ID: c.AttemptID, JobID: j.ID, Number: 1, WorkerID: c.WorkerID, ClaimToken: c.ClaimToken, Status: job.AttemptRunning, StartedAt: c.StartedAt}
		if page.HasMore || len(page.Attempts) != 1 || !reflect.DeepEqual(page.Attempts[0], want) {
			t.Fatal("attempt mismatch or unexpected completion fields")
		}
	}
}

func TestPostgresClaimEligibility(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r := NewJobs(p)
	scheduleSQL(t, p, `INSERT INTO jobs(name,target_url,method,payload,max_attempts,attempt_count,initial_backoff_ms,max_backoff_ms,timeout_ms,
 status,scheduled_at,worker_id,claim_token,lease_expires_at,completed_at)
 SELECT label,'https://example.org','GET','{}',100,CASE label WHEN 'spent' THEN 100 WHEN 'last' THEN 99 ELSE 1 END,1,2,1000,
 state,CASE WHEN label='future' THEN now()+interval '1 day' ELSE now() END,
 CASE WHEN state='running' THEN 'original' END,CASE WHEN state='running' THEN gen_random_uuid() END,
 CASE WHEN label='expired' THEN now()-interval '1 day' WHEN state='running' THEN now()+interval '1 day' END,
 CASE WHEN state IN ('succeeded','cancelled','dead_letter') THEN now() END
 FROM (VALUES ('future','pending'),('delayed','scheduled'),('retry','retry_wait'),('cancelled','cancelled'),
 ('done','succeeded'),('dead','dead_letter'),('busy','running'),('expired','running'),('spent','pending'),('last','pending')) v(label,state)`)
	before, err := r.List(ctx, ListOptions{Limit: 100})
	must(t, err)
	got := claimBatch(t, ctx, r, 100, time.Minute)
	if len(got) != 1 || got[0].Name != "last" || got[0].AttemptNumber != 100 {
		t.Fatal("wrong eligibility or last attempt")
	}
	if len(claimBatch(t, ctx, r, 100, time.Minute)) != 0 {
		t.Fatal("claimed ineligible work")
	}
	after, err := r.List(ctx, ListOptions{Limit: 100})
	must(t, err)
	for i, j := range before {
		if j.ID != got[0].JobID && !reflect.DeepEqual(j, after[i]) {
			t.Errorf("%s changed", j.Name)
		}
	}
}

func TestPostgresClaimOrder(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r := NewJobs(p)
	// Insert in reverse selection order, with IDs that oppose the time ties.
	scheduleSQL(t, p, `INSERT INTO jobs(id,name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,
 status,priority,scheduled_at,created_at)
 SELECT ('00000000-0000-0000-0000-00000000000'||n)::uuid,n::text,'https://example.org','GET','{}',1,1,2,1000,
 'pending',priority,now()-age*interval '1 hour',now()-created*interval '1 hour'
 FROM (VALUES (1,0,6,6),(2,1,2,3),(4,1,2,4),(3,1,2,4),(5,1,3,3),(6,2,1,1)) v(n,priority,age,created)`)
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT id FROM jobs WHERE name='6' FOR UPDATE")
	must(t, err)
	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	first := claimBatch(t, short, r, 3, time.Minute)
	must(t, tx.Rollback(ctx))
	second := claimBatch(t, ctx, r, 100, time.Minute)
	if len(first) != 3 || len(second) != 3 {
		t.Fatal("wrong batch limit")
	}
	var order []string
	for _, c := range append(first, second...) {
		order = append(order, c.Name)
	}
	if !slices.Equal(order, []string{"5", "3", "4", "6", "2", "1"}) {
		t.Fatalf("order %v", order)
	}
}

func TestPostgresClaimScheduler(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r, s := NewJobs(p), NewSchedules(p)
	due := databaseTime(t, p).Add(-time.Hour)
	in := example()
	in.Status, in.ScheduledAt = job.Scheduled, &due
	delayed, err := r.Create(ctx, in)
	must(t, err)
	rec := dueSchedule(t, p, "recurring", due)
	if len(claimBatch(t, ctx, r, 2, time.Minute)) != 0 {
		t.Fatal("claimed before promotion")
	}
	n, err := s.PromoteDue(ctx, 1)
	must(t, err)
	result, err := s.MaterializeDue(ctx, 1)
	must(t, err)
	got := claimBatch(t, ctx, r, 2, time.Minute)
	if n != 1 || result.Created != 1 || len(got) != 2 {
		t.Fatal("missing scheduled work")
	}
	// Revisit the same occurrence while running.
	scheduleSQL(t, p, "UPDATE recurring_schedules SET next_run_at=$1", due)
	result, err = s.MaterializeDue(ctx, 1)
	must(t, err)
	n, err = s.PromoteDue(ctx, 2)
	must(t, err)
	if result.Existing != 1 || n != 0 || countJobs(t, p) != 2 {
		t.Fatal("scheduler duplicated work")
	}
	for _, c := range got {
		j, err := r.Get(ctx, c.JobID)
		must(t, err)
		if j.Status != job.Running || j.ClaimToken == nil || *j.ClaimToken != c.ClaimToken || !j.ScheduledAt.Equal(due) {
			t.Fatal("lost ownership or eligibility")
		}
		if j.ID != delayed.ID && (j.ScheduleID == nil || *j.ScheduleID != rec.ID || j.OccurrenceAt == nil || !j.OccurrenceAt.Equal(due) || !reflect.DeepEqual(j.Task, rec.Task)) {
			t.Fatal("lost recurring identity or task")
		}
	}
}

func seedQueue(t *testing.T, p *pgxpool.Pool, n int) {
	t.Helper()
	scheduleSQL(t, p, `INSERT INTO jobs(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status,priority,scheduled_at)
 SELECT i::text,'https://example.org','GET','{}',1,1,2,1000,'pending',i%7,now()-(i%17)*interval '1 second'
 FROM generate_series(1,$1::integer) i`, n)
}

func TestPostgresClaimConcurrency(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	const workers, batch = 8, 16
	seedQueue(t, p, workers*batch)
	type result struct {
		worker string
		claims []ClaimedJob
		err    error
	}
	results := make(chan result, workers)
	start := make(chan struct{})
	for i := range workers {
		r := NewJobs(anotherPool(t, ctx, dsn))
		go func() {
			<-start
			id := fmt.Sprintf("worker-%d", i)
			claims, err := r.Claim(ctx, id, batch, time.Minute)
			results <- result{id, claims, err}
		}()
	}
	close(start)
	byID := make(map[string]ClaimedJob)
	tokens := make(map[string]bool)
	for range workers {
		res := <-results
		if res.err != nil || len(res.claims) != batch {
			t.Fatalf("%s got %d jobs, error %v", res.worker, len(res.claims), res.err)
		}
		for _, c := range res.claims {
			if _, exists := byID[c.JobID]; exists || tokens[c.ClaimToken] || !ValidID(c.ClaimToken) || c.WorkerID != res.worker || c.AttemptNumber != 1 {
				t.Fatal("duplicate job, duplicate token or invalid owner")
			}
			byID[c.JobID] = c
			tokens[c.ClaimToken] = true
		}
	}
	if len(claimBatch(t, ctx, NewJobs(p), 100, time.Minute)) != 0 {
		t.Fatal("reacquired running jobs")
	}
	rows, err := p.Query(ctx, `SELECT j.id::text,a.id::text,j.worker_id,j.claim_token::text,j.lease_expires_at
 FROM jobs j JOIN job_attempts a ON a.job_id=j.id
 WHERE j.status='running' AND a.status='running' AND j.attempt_count=1 AND j.attempt_count<=j.max_attempts
 AND j.attempt_count=a.attempt_number AND j.worker_id=a.worker_id AND j.claim_token=a.claim_token AND j.updated_at=a.started_at`)
	must(t, err)
	defer rows.Close()
	for rows.Next() {
		var id, attempt, worker, token string
		var lease time.Time
		must(t, rows.Scan(&id, &attempt, &worker, &token, &lease))
		c, ok := byID[id]
		if !ok || c.AttemptID != attempt || c.WorkerID != worker || c.ClaimToken != token || !lease.Equal(c.LeaseExpiresAt) {
			t.Fatal("incorrect persisted ownership")
		}
		delete(byID, id)
	}
	must(t, rows.Err())
	var attempts int
	must(t, p.QueryRow(ctx, "SELECT count(*) FROM job_attempts").Scan(&attempts))
	if attempts != workers*batch || len(byID) != 0 {
		t.Fatal("missing or extra attempts")
	}
	t.Logf("%d independent pools, %d distinct tokens and %d matching attempts", workers, len(tokens), attempts)
}

func TestPostgresClaimPlan(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	seedQueue(t, p, 10000)
	scheduleSQL(t, p, `UPDATE jobs SET status='scheduled',scheduled_at=now()+interval '1 day' WHERE priority=3`)
	scheduleSQL(t, p, "ANALYZE jobs")
	rows, err := p.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) "+lockJobsSQL, 16)
	must(t, err)
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	must(t, err)
	plan := strings.Join(lines, "\n")
	t.Log("\n" + plan)
	if !strings.Contains(plan, "jobs_pending") {
		t.Error("expected ordered pending index for this workload")
	}
}
