package postgres

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
)

func TestRecoveryLimit(t *testing.T) {
	for _, n := range []int{-1, 0, 1001} {
		if _, err := new(Schedules).RecoverExpiredJobs(t.Context(), n); err != ErrInvalid {
			t.Fatal(err)
		}
	}
}

func recoverBatch(t *testing.T, r *Schedules, n, pending, dead int) {
	t.Helper()
	got, err := r.RecoverExpiredJobs(t.Context(), n)
	must(t, err)
	if got != (scheduler.RecoveryResult{Recovered: pending + dead, Pending: pending, DeadLetter: dead, Abandoned: pending + dead}) {
		t.Fatalf("unexpected recovery %+v", got)
	}
}

func TestPostgresRecoveryHistory(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	jobs, s := NewJobs(p), NewSchedules(p)
	key := "stable"
	in := Submission{Task: example().Task, IdempotencyKey: &key}
	original, _, err := jobs.Submit(ctx, in)
	must(t, err)
	var previous ClaimedJob
	for n := 1; n <= 3; n++ {
		claims, err := jobs.Claim(ctx, fmt.Sprintf("worker-%d", n), 1, time.Minute)
		must(t, err)
		if len(claims) != 1 {
			t.Fatal("missing claim")
		}
		c := claims[0]
		if c.JobID != original.ID || int(c.AttemptNumber) != n || c.ClaimToken == previous.ClaimToken || c.AttemptID == previous.AttemptID {
			t.Fatal("claim identity")
		}
		if n > 1 {
			if _, err := jobs.RenewLease(ctx, previous, time.Hour); err != ErrOwnershipLost {
				t.Fatal(err)
			}
			if err := jobs.Complete(ctx, previous, job.ExecutionResult{HTTPStatus: 200}); err != ErrOwnershipLost {
				t.Fatal(err)
			}
		}
		recoverBatch(t, s, 1000, 0, 0)
		scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=clock_timestamp()")
		pending := 1
		if n == 3 {
			pending = 0
		}
		recoverBatch(t, s, 1, pending, 1-pending)
		recoverBatch(t, s, 1, 0, 0)
		j, created, err := jobs.Submit(ctx, in)
		must(t, err)
		if created || j.ID != original.ID || j.AttemptCount != int32(n) || !j.ScheduledAt.Equal(original.ScheduledAt) || !reflect.DeepEqual(j.Task, original.Task) || j.WorkerID != nil || j.ClaimToken != nil || j.LeaseExpiresAt != nil || j.LastError == nil || *j.LastError != "lease_expired" {
			t.Fatal("job identity or ownership")
		}
		if n < 3 && (j.Status != job.Pending || j.CompletedAt != nil) || n == 3 && (j.Status != job.DeadLetter || j.CompletedAt == nil || !j.CompletedAt.Equal(j.UpdatedAt)) {
			t.Fatal("attempt budget")
		}
		page, err := jobs.Attempts(ctx, c.JobID, 10, 0)
		must(t, err)
		if len(page.Attempts) != n {
			t.Fatal("history length")
		}
		for _, a := range page.Attempts {
			if a.Status != job.AttemptAbandoned || a.Error == nil || *a.Error != "lease_expired" || a.CompletedAt == nil || a.HTTPStatus != nil || a.Response != nil {
				t.Fatal("invalid abandoned attempt")
			}
		}
		a := page.Attempts[n-1]
		if a.ID != c.AttemptID || a.Number != c.AttemptNumber || a.WorkerID != c.WorkerID || a.ClaimToken != c.ClaimToken || !a.StartedAt.Equal(c.StartedAt) || !a.CompletedAt.Equal(j.UpdatedAt) {
			t.Fatal("lost history")
		}
		previous = c
	}
	if len(claimBatch(t, ctx, jobs, 1, time.Minute)) != 0 {
		t.Fatal("exhausted claim")
	}
}

func TestPostgresRecoveryNonRunning(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	seedQueue(t, p, 6)
	scheduleSQL(t, p, `UPDATE jobs SET status=v.status,completed_at=CASE WHEN v.i>3 THEN now() END
 FROM (VALUES (1,'pending'),(2,'scheduled'),(3,'retry_wait'),(4,'cancelled'),(5,'succeeded'),(6,'dead_letter')) v(i,status)
 WHERE name=v.i::text`)
	recoverBatch(t, NewSchedules(p), 10, 0, 0)
	var n int
	must(t, p.QueryRow(ctx, "SELECT count(distinct status) FROM jobs").Scan(&n))
	if n != 6 {
		t.Fatal("non-running jobs changed")
	}
}

func TestPostgresRecoveryOccurrence(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	s := NewSchedules(p)
	dueSchedule(t, p, "occurrence", databaseTime(t, p).Add(-time.Minute))
	_, err := s.MaterializeDue(ctx, 1)
	must(t, err)
	jobs := NewJobs(p)
	c := claimBatch(t, ctx, jobs, 1, time.Minute)[0]
	before, err := jobs.Get(ctx, c.JobID)
	must(t, err)
	scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=now()")
	recoverBatch(t, s, 1, 1, 0)
	after, err := jobs.Get(ctx, c.JobID)
	must(t, err)
	if after.ScheduleID == nil || after.OccurrenceAt == nil || !reflect.DeepEqual(before.ScheduleID, after.ScheduleID) || !reflect.DeepEqual(before.OccurrenceAt, after.OccurrenceAt) {
		t.Fatal("occurrence changed")
	}
}

func TestPostgresRecoveryConcurrent(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	seedQueue(t, p, 40)
	if len(claimBatch(t, ctx, NewJobs(p), 40, time.Minute)) != 40 {
		t.Fatal("claim")
	}
	scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=now()")
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	var first, second string
	must(t, tx.QueryRow(ctx, "SELECT id::text FROM jobs ORDER BY id LIMIT 1 FOR UPDATE").Scan(&first))
	must(t, p.QueryRow(ctx, "SELECT id::text FROM jobs ORDER BY id OFFSET 1 LIMIT 1").Scan(&second))
	s := NewSchedules(p)
	recoverBatch(t, s, 1, 0, 1)
	j, err := NewJobs(p).Get(ctx, second)
	must(t, err)
	if j.Status != job.DeadLetter {
		t.Fatal("out of order")
	}
	start := make(chan struct{})
	totals := make(chan int, 4)
	for range 4 {
		repo := NewSchedules(anotherPool(t, ctx, dsn))
		go func() {
			<-start
			sum := 0
			for range 16 {
				result, err := repo.RecoverExpiredJobs(ctx, 3)
				if err != nil || result.Recovered > 3 || result.DeadLetter != result.Recovered || result.Abandoned != result.Recovered {
					t.Error("invalid batch", err)
					break
				}
				sum += result.Recovered
				if result.Recovered == 0 {
					break
				}
			}
			totals <- sum
		}()
	}
	close(start)
	sum := 0
	for range 4 {
		sum += <-totals
	}
	if sum != 38 {
		t.Fatal(sum)
	}
	must(t, tx.Commit(ctx))
	recoverBatch(t, s, 3, 0, 1)
	recoverBatch(t, s, 3, 0, 0)
	var count int
	must(t, p.QueryRow(ctx, `SELECT count(*) FROM jobs j JOIN job_attempts a ON j.id=a.job_id
 WHERE j.status='dead_letter' AND j.max_attempts=1 AND a.status='abandoned' AND j.completed_at=a.completed_at`).Scan(&count))
	if count != 40 {
		t.Fatal(count)
	}
}

func TestPostgresRecoveryRace(t *testing.T) {
	for _, op := range []string{"renew", "complete"} {
		for _, state := range []string{"valid", "expired"} {
			t.Run(op+"/"+state, func(t *testing.T) {
				ctx, p, dsn := scheduleFixture(t)
				c := owned(t, ctx, p)
				jobs := NewJobs(anotherPool(t, ctx, dsn))
				s := NewSchedules(p)
				// Pause the winning transaction after both locks but before commit.
				scheduleSQL(t, p, `CREATE TABLE barrier(i int);
 CREATE FUNCTION pause_write() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 PERFORM 1 FROM barrier; RETURN NEW; END $$;`)
				if state == "expired" {
					scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=now()")
				}
				scheduleSQL(t, p, "CREATE TRIGGER pause BEFORE UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION pause_write()")
				tx, err := p.Begin(ctx)
				must(t, err)
				defer tx.Rollback(ctx)
				_, err = tx.Exec(ctx, "LOCK TABLE barrier IN ACCESS EXCLUSIVE MODE")
				must(t, err)
				worker := func() error {
					if op == "complete" {
						return jobs.Complete(ctx, c, job.ExecutionResult{HTTPStatus: 204})
					}
					_, err := jobs.RenewLease(ctx, c, time.Hour)
					return err
				}
				done := make(chan error, 1)
				if state == "valid" {
					go func() { done <- worker() }()
					blockedBy(t, ctx, p, int32(tx.Conn().PgConn().PID()))
					recoverBatch(t, s, 1, 0, 0)
				} else {
					if err := worker(); err != ErrOwnershipLost {
						t.Fatal(err)
					}
					go func() {
						res, err := s.RecoverExpiredJobs(ctx, 1)
						if res.Abandoned != 1 {
							t.Error("recovery lost")
						}
						done <- err
					}()
					pid := blockedBy(t, ctx, p, int32(tx.Conn().PgConn().PID()))
					stale := make(chan error, 1)
					go func() { stale <- worker() }()
					blockedBy(t, ctx, p, pid)
					must(t, tx.Commit(ctx))
					if err := <-stale; err != ErrOwnershipLost {
						t.Fatal(err)
					}
				}
				if state == "valid" {
					must(t, tx.Commit(ctx))
				}
				must(t, <-done)
				recoverBatch(t, s, 1, 0, 0)
				j, err := jobs.Get(ctx, c.JobID)
				must(t, err)
				page, err := jobs.Attempts(ctx, c.JobID, 2, 0)
				must(t, err)
				a := page.Attempts[0]
				switch {
				case state == "expired":
					if j.Status != job.DeadLetter || a.Status != job.AttemptAbandoned {
						t.Fatal("stale write")
					}
				case op == "complete":
					if j.Status != job.Succeeded || a.Status != job.AttemptSucceeded {
						t.Fatal("lost completion")
					}
				default:
					if j.Status != job.Running || a.Status != job.AttemptRunning || !j.LeaseExpiresAt.After(c.LeaseExpiresAt) {
						t.Fatal("lost renewal")
					}
				}
			})
		}
	}
}

func TestPostgresRecoveryFailures(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	c := owned(t, ctx, p)
	s := NewSchedules(p)
	scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=now()")
	fail := func(ctx context.Context, want error) {
		t.Helper()
		res, err := s.RecoverExpiredJobs(ctx, 10)
		if err != want || res != (scheduler.RecoveryResult{}) {
			t.Fatal(err, res)
		}
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	fail(cancelled, context.Canceled)
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "LOCK TABLE job_attempts IN ACCESS EXCLUSIVE MODE")
	must(t, err)
	limited, err := Open(ctx, dsn, 1)
	must(t, err)
	defer limited.Close()
	scheduleSQL(t, limited, "SET lock_timeout='50ms'")
	if res, err := NewSchedules(limited).RecoverExpiredJobs(ctx, 10); err != ErrDatabase || res != (scheduler.RecoveryResult{}) {
		t.Fatal("lock timeout", err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	fail(short, context.DeadlineExceeded)
	must(t, tx.Rollback(ctx))
	scheduleSQL(t, p, `CREATE FUNCTION suppress() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
 CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private'; END $$`)
	for _, table := range []string{"jobs", "job_attempts", "commit"} {
		if table == "commit" {
			scheduleSQL(t, p, "CREATE CONSTRAINT TRIGGER fail AFTER UPDATE ON jobs DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit()")
			fail(ctx, ErrDatabase)
			table = "jobs"
		} else {
			scheduleSQL(t, p, "CREATE TRIGGER fail BEFORE UPDATE ON "+table+" FOR EACH ROW EXECUTE FUNCTION suppress()")
			fail(ctx, scheduler.ErrInconsistent)
		}
		scheduleSQL(t, p, "DROP TRIGGER fail ON "+table)
		var intact bool
		must(t, p.QueryRow(ctx, `SELECT j.status='running' AND a.status='running' AND j.claim_token=a.claim_token
 FROM jobs j JOIN job_attempts a ON a.job_id=j.id WHERE j.id=$1`, c.JobID).Scan(&intact))
		if !intact {
			t.Fatal("partial recovery")
		}
	}
	recoverBatch(t, s, 1, 0, 1)
	p.Close()
	fail(ctx, ErrDatabase)
}

func TestPostgresRecoveryInconsistent(t *testing.T) {
	for _, change := range []string{
		"DELETE FROM job_attempts",
		"UPDATE job_attempts SET attempt_number=2",
		"UPDATE job_attempts SET worker_id='other'",
		"UPDATE job_attempts SET claim_token=gen_random_uuid()",
		"UPDATE job_attempts SET status='failed',completed_at=now()",
		"INSERT INTO job_attempts(job_id,attempt_number,worker_id,claim_token,status) SELECT id,2,worker_id,gen_random_uuid(),'running' FROM jobs",
	} {
		ctx, p, _ := scheduleFixture(t)
		c := owned(t, ctx, p)
		scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=now()")
		scheduleSQL(t, p, change)
		res, err := NewSchedules(p).RecoverExpiredJobs(ctx, 1)
		if err != scheduler.ErrInconsistent || res.Recovered != 0 {
			t.Fatal(err)
		}
		j, err := NewJobs(p).Get(ctx, c.JobID)
		must(t, err)
		if j.Status != job.Running {
			t.Fatal("manufactured recovery")
		}
	}
}
