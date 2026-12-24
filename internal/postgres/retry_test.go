package postgres

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

var unavailableHTTP = job.ExecutionResult{Failure: job.HTTPStatus, HTTPStatus: 503, Response: "busy"}

func retryClaim(t *testing.T, ctx context.Context, p *pgxpool.Pool) ClaimedJob {
	t.Helper()
	in := example()
	in.InitialBackoffMS = 60000
	in.MaxBackoffMS = 120000
	jobs := NewJobs(p)
	_, err := jobs.Create(ctx, in)
	must(t, err)
	return claimBatch(t, ctx, jobs, 1, time.Minute)[0]
}

func promoteRetry(t *testing.T, ctx context.Context, s *Schedules, n int, want int64) {
	t.Helper()
	got, err := s.PromoteDueRetries(ctx, n)
	must(t, err)
	if got != want {
		t.Fatal("promoted", got, "want", want)
	}
}

func TestPostgresRetryLifecycle(t *testing.T) {
	for _, end := range []string{"success", "exhausted", "mixed", "permanent", "single"} {
		t.Run(end, func(t *testing.T) {
			ctx, p, dsn := scheduleFixture(t)
			r, s := NewJobs(p), NewSchedules(p)
			key := "stable"
			in := Submission{Task: example().Task, IdempotencyKey: &key}
			in.InitialBackoffMS, in.MaxBackoffMS = 60000, 100000
			if end == "single" {
				in.MaxAttempts = 1
			}
			original, _, err := r.Submit(ctx, in)
			must(t, err)
			var old ClaimedJob
			for n := int32(1); n <= in.MaxAttempts; n++ {
				c := claimBatch(t, ctx, r, 1, time.Minute)[0]
				if c.JobID != original.ID || c.AttemptNumber != n || c.AttemptID == old.AttemptID || c.ClaimToken == old.ClaimToken {
					t.Fatal("claim identity")
				}
				if n > 1 {
					if err := r.Complete(ctx, old, unavailableHTTP); err != ErrOwnershipLost {
						t.Fatal(err)
					}
					if _, err := r.RenewLease(ctx, old, time.Minute); err != ErrOwnershipLost {
						t.Fatal(err)
					}
				}
				old = c
				// Deliberately lie about both the budget and backoff in the claim.
				c.RetryPolicy = job.RetryPolicy{MaxAttempts: 1, InitialBackoffMS: 1, MaxBackoffMS: 1}
				if n == in.MaxAttempts {
					c.MaxAttempts = 100
				}
				if end == "mixed" && n == 2 {
					scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=now()")
					recoverBatch(t, s, 1, 1, 0)
					continue
				}
				result := unavailableHTTP
				if end == "permanent" {
					result.HTTPStatus = 400
				}
				if end == "success" && n == 3 {
					result = job.ExecutionResult{HTTPStatus: 200}
				}
				before := databaseTime(t, p)
				d, err := r.CompleteWithDecision(ctx, c, result)
				must(t, err)
				j, created, err := r.Submit(ctx, in)
				must(t, err)
				page, err := r.Attempts(ctx, j.ID, 10, 0)
				must(t, err)
				if created || j.ID != original.ID || j.AttemptCount != n || len(page.Attempts) != int(n) || j.WorkerID != nil || j.LeaseExpiresAt != nil || j.ClaimToken != nil || d.Remaining != in.MaxAttempts-n || j.Status != d.Status {
					t.Fatal("identity, count or ownership")
				}
				a := page.Attempts[n-1]
				if a.ID != c.AttemptID || a.CompletedAt == nil || !a.CompletedAt.Equal(j.UpdatedAt) || a.CompletedAt.Before(before) || a.CompletedAt.After(databaseTime(t, p)) || a.HTTPStatus == nil || int(*a.HTTPStatus) != result.HTTPStatus {
					t.Fatal("atomic result")
				}
				for i, h := range page.Attempts {
					expected := job.AttemptFailed
					if i == 1 && end == "mixed" {
						expected = job.AttemptAbandoned
					}
					if i == 2 && end == "success" {
						expected = job.AttemptSucceeded
					}
					if int(h.Number) != i+1 || h.Status != expected {
						t.Fatal("history", i, h.Status)
					}
				}
				if result.Failure != "" && (a.Error == nil || *a.Error != "http_status" || a.Response == nil || *a.Response != "busy" || j.LastError == nil || *j.LastError != "http_status") {
					t.Fatal("failure details")
				}
				if end == "permanent" || n == in.MaxAttempts {
					want := job.DeadLetter
					if end == "success" {
						want = job.Succeeded
						if j.LastError != nil {
							t.Fatal("stale error")
						}
					}
					if j.Status != want || j.CompletedAt == nil || !j.CompletedAt.Equal(j.UpdatedAt) || d.DelayMS != 0 {
						t.Fatal("terminal result")
					}
					break
				}
				upper := int64(60000)
				if n == 2 {
					upper = 100000
				}
				if j.Status != job.RetryWait || j.CompletedAt != nil || d.DelayMS < upper/2 || d.DelayMS > upper || j.ScheduledAt.Sub(j.UpdatedAt) != time.Duration(d.DelayMS)*time.Millisecond {
					t.Fatal("wrong delay", d)
				}
				// Recreate both repositories before promotion. No process-local timer survives.
				other := anotherPool(t, ctx, dsn)
				r, s = NewJobs(other), NewSchedules(other)
				promoteRetry(t, ctx, s, 1, 0)
				persisted, err := r.Get(ctx, j.ID)
				must(t, err)
				if !reflect.DeepEqual(j, persisted) || len(claimBatch(t, ctx, r, 1, time.Minute)) != 0 {
					t.Fatal("early promotion")
				}
				scheduleSQL(t, p, "UPDATE jobs SET scheduled_at=now()")
				promoteRetry(t, ctx, s, 1, 1)
				promoteRetry(t, ctx, s, 1, 0)
			}
			promoteRetry(t, ctx, s, 1, 0)
			if len(claimBatch(t, ctx, r, 1, time.Minute)) != 0 {
				t.Fatal("extra attempt")
			}
		})
	}
}

func TestPostgresRetryOccurrence(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	dueSchedule(t, p, "recurring", databaseTime(t, p).Add(-time.Minute))
	_, err := NewSchedules(p).MaterializeDue(ctx, 1)
	must(t, err)
	r := NewJobs(p)
	c := claimBatch(t, ctx, r, 1, time.Minute)[0]
	before, err := r.Get(ctx, c.JobID)
	must(t, err)
	must(t, r.Complete(ctx, c, unavailableHTTP))
	after, err := r.Get(ctx, c.JobID)
	must(t, err)
	if after.Status != job.RetryWait || after.ScheduledAt.Equal(before.ScheduledAt) || before.ScheduleID == nil || !reflect.DeepEqual(before.ScheduleID, after.ScheduleID) || !reflect.DeepEqual(before.OccurrenceAt, after.OccurrenceAt) {
		t.Fatal("occurrence identity")
	}
}

func TestPostgresRetryPromotion(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	seedQueue(t, p, 24)
	scheduleSQL(t, p, "UPDATE jobs SET max_attempts=2")
	r, s := NewJobs(p), NewSchedules(p)
	for _, c := range claimBatch(t, ctx, r, 24, time.Minute) {
		must(t, r.Complete(ctx, c, unavailableHTTP))
	}
	scheduleSQL(t, p, "UPDATE jobs SET scheduled_at=now()")
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	var first, second string
	must(t, tx.QueryRow(ctx, "SELECT id::text FROM jobs ORDER BY id LIMIT 1 FOR UPDATE").Scan(&first))
	must(t, p.QueryRow(ctx, "SELECT id::text FROM jobs ORDER BY id OFFSET 1 LIMIT 1").Scan(&second))
	promoteRetry(t, ctx, s, 1, 1)
	j, err := r.Get(ctx, second)
	must(t, err)
	if j.Status != job.Pending {
		t.Fatal("order")
	}
	gate := make(chan struct{})
	done := make(chan int64, 4)
	for range 4 {
		other := NewSchedules(anotherPool(t, ctx, dsn))
		go func() {
			<-gate
			var total int64
			for range 12 {
				n, err := other.PromoteDueRetries(ctx, 2)
				if err != nil || n > 2 {
					t.Error("invalid promotion", err)
					break
				}
				total += n
				if n == 0 {
					break
				}
			}
			done <- total
		}()
	}
	close(gate)
	var total int64
	for range 4 {
		total += <-done
	}
	if total != 22 {
		t.Fatal(total)
	}
	must(t, tx.Commit(ctx))
	scheduleSQL(t, p, "UPDATE jobs SET max_attempts=1 WHERE id=$1", first)
	promoteRetry(t, ctx, s, 1000, 0)
	var count int
	must(t, p.QueryRow(ctx, `SELECT count(*) FROM jobs j JOIN job_attempts a ON j.id=a.job_id WHERE j.status='pending' AND j.attempt_count=1 AND a.status='failed'`).Scan(&count))
	if count != 23 {
		t.Fatal(count)
	}
	for _, n := range []int{-1, 0, 1001} {
		if _, err := s.PromoteDueRetries(ctx, n); err != ErrInvalid {
			t.Fatal(err)
		}
	}
}

func TestPostgresRetryRaces(t *testing.T) {
	for _, op := range []string{"complete", "renew", "recover", "expired", "cancel", "claim"} {
		t.Run(op, func(t *testing.T) {
			ctx, p, dsn := scheduleFixture(t)
			c := retryClaim(t, ctx, p)
			r := NewJobs(p)
			other := anotherPool(t, ctx, dsn)
			peer, s := NewJobs(other), NewSchedules(other)
			if op == "cancel" || op == "claim" {
				must(t, r.Complete(ctx, c, unavailableHTTP))
				scheduleSQL(t, p, "UPDATE jobs SET scheduled_at=now()")
				if op == "claim" {
					promoteRetry(t, ctx, s, 1, 1)
				}
			}
			tx, err := p.Begin(ctx)
			must(t, err)
			defer tx.Rollback(ctx)
			_, err = tx.Exec(ctx, "SELECT id FROM jobs FOR UPDATE")
			must(t, err)
			done := make(chan error, 1)
			go func() {
				if op == "cancel" || op == "claim" {
					_, err := r.Cancel(ctx, c.JobID)
					done <- err
					return
				}
				done <- r.Complete(ctx, c, unavailableHTTP)
			}()
			waiter := blockedBy(t, ctx, p, int32(tx.Conn().PgConn().PID()))
			// Expire only after completion has begun waiting for the job lock.
			if op == "expired" {
				_, err = tx.Exec(ctx, "UPDATE jobs SET lease_expires_at=clock_timestamp()")
				must(t, err)
			}
			concurrent := make(chan error, 1)
			go func() {
				switch op {
				case "complete":
					concurrent <- peer.Complete(ctx, c, unavailableHTTP)
				case "renew":
					_, err := peer.RenewLease(ctx, c, time.Hour)
					concurrent <- err
				case "recover", "expired":
					_, err := s.RecoverExpiredJobs(ctx, 1)
					concurrent <- err
				case "claim":
					_, err := peer.Claim(ctx, "replacement", 1, time.Minute)
					concurrent <- err
				case "cancel":
					_, err := s.PromoteDueRetries(ctx, 1)
					concurrent <- err
				}
			}()
			if op == "complete" || op == "renew" {
				// Both operations must be queued before releasing the first lock.
				blockedBy(t, ctx, p, waiter)
			}
			must(t, tx.Commit(ctx))
			a, b := <-done, <-concurrent
			if op == "expired" {
				if a != ErrOwnershipLost {
					t.Fatal(a)
				}
				must(t, b)
				_, err = s.RecoverExpiredJobs(ctx, 1)
				must(t, err)
			} else {
				must(t, a)
				if b != nil && b != ErrOwnershipLost {
					t.Fatal(b)
				}
				if op == "complete" && b != ErrOwnershipLost {
					t.Fatal("duplicate completion")
				}
			}
			j, err := r.Get(ctx, c.JobID)
			must(t, err)
			page, err := r.Attempts(ctx, c.JobID, 10, 0)
			must(t, err)
			want, status := job.RetryWait, job.AttemptFailed
			switch op {
			case "expired":
				want, status = job.Pending, job.AttemptAbandoned
			case "cancel", "claim":
				want = job.Cancelled
				promoteRetry(t, ctx, s, 1, 0)
			}
			if j.Status != want || len(page.Attempts) != 1 || page.Attempts[0].Status != status {
				t.Fatal(j.Status)
			}
		})
	}
}

func TestPostgresRetryRollback(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	c := retryClaim(t, ctx, p)
	r := NewJobs(p)
	check := func(ctx context.Context, repo *Jobs, want error) {
		t.Helper()
		d, err := repo.CompleteWithDecision(ctx, c, unavailableHTTP)
		if err != want || d != (job.Completion{}) {
			t.Fatal(err, d)
		}
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	check(cancelled, r, context.Canceled)
	closed := anotherPool(t, ctx, dsn)
	closed.Close()
	check(ctx, NewJobs(closed), ErrDatabase)
	scheduleSQL(t, p, `CREATE FUNCTION fail_retry() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private'; END $$`)
	for _, target := range []string{"jobs", "job_attempts", "commit"} {
		sql := "CREATE TRIGGER fail BEFORE UPDATE ON " + target
		if target == "commit" {
			target = "jobs"
			sql = "CREATE CONSTRAINT TRIGGER fail AFTER UPDATE ON jobs DEFERRABLE INITIALLY DEFERRED"
		}
		scheduleSQL(t, p, sql+" FOR EACH ROW EXECUTE FUNCTION fail_retry()")
		check(ctx, r, ErrDatabase)
		scheduleSQL(t, p, "DROP TRIGGER fail ON "+target)
		j, err := r.Get(ctx, c.JobID)
		must(t, err)
		page, err := r.Attempts(ctx, c.JobID, 1, 0)
		must(t, err)
		if j.Status != job.Running || !j.ScheduledAt.Equal(c.ScheduledAt) || j.ClaimToken == nil || *j.ClaimToken != c.ClaimToken || page.Attempts[0].Status != job.AttemptRunning || page.Attempts[0].CompletedAt != nil {
			t.Fatal("partial retry")
		}
	}
	must(t, r.Complete(ctx, c, unavailableHTTP))
	scheduleSQL(t, p, `UPDATE jobs SET scheduled_at=now(); CREATE TRIGGER fail BEFORE UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION fail_retry()`)
	if n, err := NewSchedules(p).PromoteDueRetries(ctx, 1); n != 0 || err != ErrDatabase {
		t.Fatal(n, err)
	}
	j, err := r.Get(ctx, c.JobID)
	must(t, err)
	if j.Status != job.RetryWait {
		t.Fatal("partial promotion")
	}
}
