package postgres

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

func owned(t *testing.T, ctx context.Context, p *pgxpool.Pool) ClaimedJob {
	t.Helper()
	seedQueue(t, p, 1)
	got := claimBatch(t, ctx, NewJobs(p), 1, time.Minute)
	if len(got) != 1 {
		t.Fatal("no claim")
	}
	return got[0]
}

func TestPostgresComplete(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r := NewJobs(p)
	for _, result := range []job.ExecutionResult{
		{HTTPStatus: 201, Response: strings.Repeat("x", 8192)},
		{HTTPStatus: 503, Response: "busy", Failure: job.HTTPStatus},
		{Failure: job.Timeout},
	} {
		c := owned(t, ctx, p)
		before := databaseTime(t, p)
		must(t, r.Complete(ctx, c, result))
		after := databaseTime(t, p)
		if err := r.Complete(ctx, c, job.ExecutionResult{HTTPStatus: 204}); err != ErrOwnershipLost {
			t.Fatal("duplicate accepted")
		}
		j, err := r.Get(ctx, c.JobID)
		must(t, err)
		page, err := r.Attempts(ctx, c.JobID, 2, 0)
		must(t, err)
		if len(page.Attempts) != 1 {
			t.Fatal("wrong history")
		}
		a := page.Attempts[0]
		if j.AttemptCount != c.AttemptNumber || j.WorkerID != nil || j.ClaimToken != nil || j.LeaseExpiresAt != nil || j.CompletedAt == nil ||
			j.CompletedAt.Before(before) || j.CompletedAt.After(after) || !j.CompletedAt.Equal(j.UpdatedAt) || a.CompletedAt == nil || !a.CompletedAt.Equal(*j.CompletedAt) ||
			a.WorkerID != c.WorkerID || a.ClaimToken != c.ClaimToken || a.ID != c.AttemptID || a.Number != c.AttemptNumber || !a.StartedAt.Equal(c.StartedAt) || !reflect.DeepEqual(j.Task, c.Task) {
			t.Fatal("completion invariants")
		}
		if !reflect.DeepEqual(a.Error, j.LastError) || (result.HTTPStatus == 0) != (a.HTTPStatus == nil) || a.HTTPStatus != nil && int(*a.HTTPStatus) != result.HTTPStatus ||
			(result.Response == "") != (a.Response == nil) || a.Response != nil && *a.Response != result.Response {
			t.Fatal("wrong result fields")
		}
		if result.Failure == "" {
			if j.Status != job.Succeeded || a.Status != job.AttemptSucceeded || j.LastError != nil {
				t.Fatal("wrong success")
			}
		} else if j.Status != job.DeadLetter || a.Status != job.AttemptFailed || j.LastError == nil || *j.LastError != string(result.Failure) {
			t.Fatal("wrong failure")
		}
		if _, err = r.Cancel(ctx, j.ID); err != ErrConflict {
			t.Fatal("terminal cancellation")
		}
	}
}

func TestPostgresCompleteOwnership(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r := NewJobs(p)
	c := owned(t, ctx, p)
	result := job.ExecutionResult{HTTPStatus: 200}
	for _, change := range []func(*ClaimedJob){
		func(c *ClaimedJob) { c.ClaimToken = c.AttemptID },
		func(c *ClaimedJob) { c.WorkerID = "another" },
		func(c *ClaimedJob) { c.AttemptNumber++ },
		func(c *ClaimedJob) { c.AttemptID = c.JobID },
		func(c *ClaimedJob) { c.JobID = c.AttemptID },
	} {
		wrong := c
		change(&wrong)
		if err := r.Complete(ctx, wrong, result); err != ErrOwnershipLost {
			t.Fatalf("stale credentials: %v", err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if r.Complete(cancelled, c, result) != context.Canceled {
		t.Fatal("ignored cancellation")
	}
	scheduleSQL(t, p, "UPDATE job_attempts SET claim_token=gen_random_uuid()")
	if r.Complete(ctx, c, result) != ErrOwnershipLost {
		t.Fatal("attempt credential mismatch accepted")
	}
	scheduleSQL(t, p, "UPDATE job_attempts SET claim_token=$1", c.ClaimToken)
	// Hold a row while moving expiry behind the eventual lock acquisition.
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT id FROM jobs FOR UPDATE")
	must(t, err)
	done := make(chan error, 1)
	go func() { done <- r.Complete(ctx, c, result) }()
	blockedBy(t, ctx, p, int32(tx.Conn().PgConn().PID()))
	_, err = tx.Exec(ctx, "UPDATE jobs SET lease_expires_at=clock_timestamp()")
	must(t, err)
	must(t, tx.Commit(ctx))
	if err := <-done; err != ErrOwnershipLost {
		t.Fatalf("expired while waiting: %v", err)
	}
	j, err := r.Get(ctx, c.JobID)
	must(t, err)
	if j.Status != job.Running || j.ClaimToken == nil || *j.ClaimToken != c.ClaimToken {
		t.Fatal("overwrote owner")
	}
}

func TestPostgresCompleteConcurrent(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	c := owned(t, ctx, p)
	start := make(chan struct{})
	done := make(chan error, 8)
	for i := range 8 {
		r := NewJobs(anotherPool(t, ctx, dsn))
		go func() {
			<-start
			result := job.ExecutionResult{HTTPStatus: 200}
			if i%2 == 0 {
				result = job.ExecutionResult{Failure: job.Timeout}
			}
			done <- r.Complete(ctx, c, result)
		}()
	}
	close(start)
	wins := 0
	for range 8 {
		switch err := <-done; err {
		case nil:
			wins++
		case ErrOwnershipLost:
		default:
			t.Fatal(err)
		}
	}
	var consistent bool
	must(t, p.QueryRow(ctx, `SELECT j.completed_at=a.completed_at AND
 ((j.status='succeeded' AND a.status='succeeded' AND a.http_status=200) OR
 (j.status='dead_letter' AND a.status='failed' AND a.error_details='timeout'))
 FROM jobs j JOIN job_attempts a ON j.id=a.job_id`).Scan(&consistent))
	if wins != 1 || !consistent {
		t.Fatalf("winners %d consistent %v", wins, consistent)
	}
}

func TestPostgresCompleteUnavailable(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	c := owned(t, ctx, p)
	result := job.ExecutionResult{HTTPStatus: 200}
	unavailable := anotherPool(t, ctx, dsn)
	unavailable.Close()
	if err := NewJobs(unavailable).Complete(ctx, c, result); err != ErrDatabase {
		t.Fatalf("closed pool error %v", err)
	}

	// A blocked completion must honor a deadline without releasing ownership.
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT id FROM job_attempts FOR UPDATE")
	must(t, err)
	short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	if err := NewJobs(p).Complete(short, c, result); err != context.DeadlineExceeded {
		t.Fatalf("blocked completion: %v", err)
	}
	must(t, tx.Rollback(ctx))
	current, err := NewJobs(p).Get(ctx, c.JobID)
	must(t, err)
	if current.Status != job.Running || current.ClaimToken == nil || *current.ClaimToken != c.ClaimToken {
		t.Fatal("lost original ownership")
	}
}

func TestPostgresCompleteRollback(t *testing.T) {
	for _, kind := range []string{"exception", "suppressed", "commit"} {
		t.Run(kind, func(t *testing.T) {
			ctx, p, _ := scheduleFixture(t)
			r := NewJobs(p)
			c := owned(t, ctx, p)
			before, err := r.Get(ctx, c.JobID)
			must(t, err)
			history, err := r.Attempts(ctx, c.JobID, 1, 0)
			must(t, err)
			body := "RAISE EXCEPTION 'sensitive failure';"
			if kind == "suppressed" {
				body = "RETURN NULL;"
			}
			scheduleSQL(t, p, `CREATE FUNCTION break_update() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN `+body+` END $$`)
			trigger := "CREATE TRIGGER fail BEFORE UPDATE ON job_attempts"
			if kind == "commit" {
				trigger = "CREATE CONSTRAINT TRIGGER fail AFTER UPDATE ON job_attempts DEFERRABLE INITIALLY DEFERRED"
			}
			scheduleSQL(t, p, trigger+" FOR EACH ROW EXECUTE FUNCTION break_update()")
			result := job.ExecutionResult{HTTPStatus: 200}
			if err := r.Complete(ctx, c, result); err != ErrDatabase {
				t.Fatalf("unsafe failure %v", err)
			}
			after, err := r.Get(ctx, c.JobID)
			must(t, err)
			attempts, err := r.Attempts(ctx, c.JobID, 1, 0)
			must(t, err)
			if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(history, attempts) {
				t.Fatal("partial completion")
			}
			scheduleSQL(t, p, "DROP TRIGGER fail ON job_attempts")
			must(t, r.Complete(ctx, c, result))
		})
	}
}
