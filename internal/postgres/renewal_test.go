package postgres

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

func TestRenewInvalid(t *testing.T) {
	id := "00000000-0000-0000-0000-000000000001"
	c := ClaimedJob{JobID: id, WorkerID: "worker", AttemptID: id, ClaimToken: id, AttemptNumber: 1}
	for _, d := range []time.Duration{0, -1, time.Second + 1, 25 * time.Hour} {
		if _, err := new(Jobs).RenewLease(t.Context(), c, d); err != ErrInvalid {
			t.Fatal(err)
		}
	}
	for _, change := range []func(*ClaimedJob){
		func(c *ClaimedJob) { c.JobID = "" }, func(c *ClaimedJob) { c.WorkerID = " invalid" }, func(c *ClaimedJob) { c.AttemptID = "bad" }, func(c *ClaimedJob) { c.ClaimToken = "" }, func(c *ClaimedJob) { c.AttemptNumber = 101 },
	} {
		bad := c
		change(&bad)
		if _, err := new(Jobs).RenewLease(t.Context(), bad, time.Second); err != ErrInvalid {
			t.Fatal(err)
		}
	}
}

func TestPostgresRenew(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	c := owned(t, ctx, p)
	r := NewJobs(p)
	before, err := r.Get(ctx, c.JobID)
	must(t, err)
	attempts, err := r.Attempts(ctx, c.JobID, 10, 0)
	must(t, err)
	for _, lease := range []time.Duration{2 * time.Minute, 3 * time.Minute, time.Second} {
		lower := databaseTime(t, p)
		res, err := r.RenewLease(ctx, c, lease)
		must(t, err)
		if res.RenewedAt.Before(lower) || res.RenewedAt.After(databaseTime(t, p)) {
			t.Fatal("database clock")
		}
		expected := res.RenewedAt.Add(lease)
		if expected.Before(*before.LeaseExpiresAt) {
			expected = *before.LeaseExpiresAt
		}
		if !res.LeaseExpiresAt.Equal(expected) {
			t.Fatal("shortened or incorrect expiry")
		}
		before.LeaseExpiresAt = &expected
		before.UpdatedAt = res.RenewedAt
		current, err := r.Get(ctx, c.JobID)
		must(t, err)
		history, err := r.Attempts(ctx, c.JobID, 10, 0)
		must(t, err)
		if !reflect.DeepEqual(current, before) || !reflect.DeepEqual(history, attempts) {
			t.Fatal("unexpected mutation")
		}
	}
	scheduleSQL(t, p, `CREATE FUNCTION fail_renew() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private'; END $$;
 CREATE CONSTRAINT TRIGGER fail AFTER UPDATE ON jobs DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_renew()`)
	if res, err := r.RenewLease(ctx, c, time.Hour); err != ErrDatabase || res != (LeaseRenewal{}) {
		t.Fatal("unconfirmed lease")
	}
	after, err := r.Get(ctx, c.JobID)
	must(t, err)
	if !reflect.DeepEqual(after, before) {
		t.Fatal("partial renewal")
	}
}

func TestPostgresRenewLost(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	c := owned(t, ctx, p)
	r := NewJobs(p)
	lost := func(bad ClaimedJob) {
		t.Helper()
		if _, err := r.RenewLease(ctx, bad, time.Minute); err != ErrOwnershipLost {
			t.Fatal(err)
		}
	}
	bad := c
	bad.WorkerID = "other"
	lost(bad)
	bad = c
	bad.AttemptNumber++
	lost(bad)
	bad = c
	bad.ClaimToken = c.JobID
	lost(bad)
	bad = c
	bad.AttemptID = c.JobID
	lost(bad)
	bad = c
	bad.JobID = c.AttemptID
	lost(bad)
	scheduleSQL(t, p, "UPDATE job_attempts SET worker_id='other'")
	lost(c)
	scheduleSQL(t, p, "UPDATE job_attempts SET worker_id=$1,status='failed',completed_at=now()", c.WorkerID)
	lost(c)
	scheduleSQL(t, p, "DELETE FROM job_attempts")
	lost(c)
	for _, status := range []string{"pending", "scheduled"} {
		scheduleSQL(t, p, "UPDATE jobs SET status=$1,worker_id=NULL,claim_token=NULL,lease_expires_at=NULL", status)
		lost(c)
	}
}

func TestPostgresRenewBlocked(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	c := owned(t, ctx, p)
	r := NewJobs(p)
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT id FROM jobs FOR UPDATE")
	must(t, err)
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if _, err = r.RenewLease(cancelled, c, time.Minute); err != context.Canceled {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if _, err = r.RenewLease(short, c, time.Minute); err != context.DeadlineExceeded {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := r.RenewLease(ctx, c, time.Minute); done <- err }()
	blockedBy(t, ctx, p, int32(tx.Conn().PgConn().PID()))
	_, err = tx.Exec(ctx, "UPDATE jobs SET lease_expires_at=clock_timestamp()")
	must(t, err)
	must(t, tx.Commit(ctx))
	if err := <-done; err != ErrOwnershipLost {
		t.Fatal("resurrected after wait", err)
	}
	if _, err = r.RenewLease(ctx, c, time.Minute); err != ErrOwnershipLost {
		t.Fatal("resurrected by retry")
	}
}

func TestPostgresRenewRace(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	c := owned(t, ctx, p)
	other := NewJobs(anotherPool(t, ctx, dsn))
	r := NewJobs(p)
	for _, finish := range []bool{false, true} {
		gate := make(chan struct{})
		done := make(chan error, 6)
		for i := range 6 {
			go func() {
				<-gate
				_, err := other.RenewLease(ctx, c, time.Duration(i+2)*time.Minute)
				done <- err
			}()
		}
		close(gate)
		if finish {
			must(t, r.Complete(ctx, c, job.ExecutionResult{HTTPStatus: 200}))
		}
		for range 6 {
			if err := <-done; err != nil && (!finish || err != ErrOwnershipLost) {
				t.Fatal(err)
			}
		}
		current, err := r.Get(ctx, c.JobID)
		must(t, err)
		if !finish && (current.LeaseExpiresAt == nil || current.LeaseExpiresAt.Before(c.StartedAt.Add(7*time.Minute))) {
			t.Fatal("lost extension")
		}
		if finish && (current.Status != job.Succeeded || current.LeaseExpiresAt != nil) {
			t.Fatal("terminal ownership")
		}
	}
	if _, err := r.RenewLease(ctx, c, time.Minute); err != ErrOwnershipLost {
		t.Fatal("terminal renewal")
	}
}
