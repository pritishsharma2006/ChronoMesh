package postgres

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

func replaySource(t *testing.T, p *pgxpool.Pool, key string) ClaimedJob {
	t.Helper()
	ctx := t.Context()
	r := NewJobs(p)
	_, _, err := r.Submit(ctx, Submission{Task: example().Task, IdempotencyKey: &key})
	must(t, err)
	c := claimBatch(t, ctx, r, 1, time.Minute)[0]
	must(t, r.Complete(ctx, c, job.ExecutionResult{Failure: job.HTTPStatus, HTTPStatus: 400, Response: "original"}))
	return c
}

func TestPostgresReplayLifecycle(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	r := NewJobs(p)
	key := "shared"
	source := replaySource(t, p, key)
	original, err := r.DeadLetter(ctx, source.JobID)
	must(t, err)
	history, err := r.Attempts(ctx, source.JobID, 10, 0)
	must(t, err)
	before := databaseTime(t, p)
	j, created, err := r.Replay(ctx, source.JobID, key)
	must(t, err)
	if !created || j.ID == source.JobID || j.ReplayedFromJobID == nil || *j.ReplayedFromJobID != source.JobID || !reflect.DeepEqual(j.Task, original.Task) ||
		j.Status != job.Pending || j.IdempotencyKey != nil || j.AttemptCount != 0 || j.WorkerID != nil || j.ClaimToken != nil || j.LeaseExpiresAt != nil ||
		j.LastError != nil || j.CompletedAt != nil || j.ScheduledAt.Before(before) || j.ScheduledAt.After(databaseTime(t, p)) {
		t.Fatal("invalid replay")
	}
	empty, err := r.Attempts(ctx, j.ID, 10, 0)
	must(t, err)
	if len(empty.Attempts) != 0 {
		t.Fatal("copied attempts")
	}
	if _, err = r.DeadLetter(ctx, j.ID); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, _, err = r.Replay(ctx, j.ID, "pending"); err != ErrConflict {
		t.Fatal(err)
	}
	if _, _, err = r.Replay(ctx, source.AttemptID, "missing"); err != ErrNotFound {
		t.Fatal(err)
	}
	c := claimBatch(t, ctx, r, 1, time.Minute)[0]
	if c.JobID != j.ID || c.AttemptNumber != 1 || c.ClaimToken == source.ClaimToken || c.AttemptID == source.AttemptID {
		t.Fatal("claim reuse")
	}
	stale := c
	stale.ClaimToken = source.ClaimToken
	if _, err = r.RenewLease(ctx, stale, time.Hour); err != ErrOwnershipLost {
		t.Fatal(err)
	}
	if err = r.Complete(ctx, stale, unavailableHTTP); err != ErrOwnershipLost {
		t.Fatal(err)
	}
	_, err = r.RenewLease(ctx, c, time.Hour)
	must(t, err)
	must(t, r.Complete(ctx, c, unavailableHTTP))
	scheduleSQL(t, p, "UPDATE jobs SET scheduled_at=now() WHERE id=$1 AND status='retry_wait'", j.ID)
	s := NewSchedules(p)
	promoteRetry(t, ctx, s, 1, 1)
	second := claimBatch(t, ctx, r, 1, time.Minute)[0]
	scheduleSQL(t, p, "UPDATE jobs SET lease_expires_at=now() WHERE id=$1", second.JobID)
	recoverBatch(t, s, 1, 1, 0)
	last := claimBatch(t, ctx, r, 1, time.Minute)[0]
	must(t, r.Complete(ctx, last, unavailableHTTP))
	page, err := r.Attempts(ctx, j.ID, 10, 0)
	must(t, err)
	if len(page.Attempts) != 3 || page.Attempts[0].Status != job.AttemptFailed || page.Attempts[1].Status != job.AttemptAbandoned || page.Attempts[2].Status != job.AttemptFailed {
		t.Fatal("wrong replay history")
	}
	again, created, err := NewJobs(anotherPool(t, ctx, dsn)).Replay(ctx, strings.ToUpper(source.JobID), key)
	must(t, err)
	if created || again.ID != j.ID || again.Status != job.DeadLetter || again.AttemptCount != 3 {
		t.Fatal("stale idempotent result")
	}
	if _, _, err = r.Replay(ctx, j.ID, key); err != ErrIdempotency {
		t.Fatal(err)
	}
	grandchild, created, err := r.Replay(ctx, j.ID, "next")
	must(t, err)
	if !created || *grandchild.ReplayedFromJobID != j.ID {
		t.Fatal("wrong generation")
	}
	cancelled, err := r.Cancel(ctx, grandchild.ID)
	must(t, err)
	if cancelled.Status != job.Cancelled || *cancelled.ReplayedFromJobID != j.ID {
		t.Fatal("cancel")
	}
	independent, created, err := r.Replay(ctx, source.JobID, "another")
	must(t, err)
	if !created || independent.ID == j.ID || *independent.ReplayedFromJobID != source.JobID {
		t.Fatal("independent replay")
	}
	after, created, err := r.Submit(ctx, Submission{Task: example().Task, IdempotencyKey: &key})
	must(t, err)
	attempts, err := r.Attempts(ctx, source.JobID, 10, 0)
	must(t, err)
	if created || !reflect.DeepEqual(after, original) || !reflect.DeepEqual(attempts, history) {
		t.Fatal("source changed")
	}
	for _, q := range []string{
		"UPDATE jobs SET replayed_from_job_id=NULL WHERE replayed_from_job_id IS NOT NULL",
		"UPDATE jobs SET replayed_from_job_id=id",
		"DELETE FROM jobs WHERE status='cancelled'",
		`INSERT INTO jobs(id,replayed_from_job_id,name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status)
 SELECT v,v,'self','https://example.org','GET','{}',1,1,1,1,'pending' FROM (SELECT gen_random_uuid() v) x`,
	} {
		if _, err := p.Exec(ctx, q); err == nil {
			t.Fatal("mutable or invalid lineage")
		}
	}
}

func TestPostgresReplayRecurring(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	s, r := NewSchedules(p), NewJobs(p)
	schedule := dueSchedule(t, p, "recurring", databaseTime(t, p).Add(-time.Minute))
	_, err := s.MaterializeDue(ctx, 1)
	must(t, err)
	c := claimBatch(t, ctx, r, 1, time.Minute)[0]
	must(t, r.Complete(ctx, c, job.ExecutionResult{Failure: job.NetworkPolicy}))
	before, err := s.Get(ctx, schedule.ID)
	must(t, err)
	original, err := r.DeadLetter(ctx, c.JobID)
	must(t, err)
	j, created, err := r.Replay(ctx, c.JobID, "one-off")
	must(t, err)
	after, err := s.Get(ctx, schedule.ID)
	must(t, err)
	current, err := r.Get(ctx, c.JobID)
	must(t, err)
	var count int
	must(t, p.QueryRow(ctx, "SELECT count(*) FROM recurring_schedules").Scan(&count))
	if !created || count != 1 || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(original, current) || original.ScheduleID == nil || original.OccurrenceAt == nil || original.ReplayedFromJobID != nil || j.ScheduleID != nil || j.OccurrenceAt != nil || *j.ReplayedFromJobID != c.JobID {
		t.Fatal("recurring replay changed schedule")
	}
}

func TestPostgresReplayListing(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r := NewJobs(p)
	seedQueue(t, p, 105)
	scheduleSQL(t, p, `UPDATE jobs SET status='dead_letter',completed_at=now()+(name::int%3)*interval '1 second' WHERE name::int<=103`)
	var all []Summary
	for offset := 0; offset <= 100; offset += 100 {
		rows, more, err := r.DeadLetters(ctx, 100, offset)
		must(t, err)
		if more != (offset == 0) {
			t.Fatal("has_more")
		}
		all = append(all, rows...)
	}
	if len(all) != 103 {
		t.Fatal("page size")
	}
	for i, j := range all {
		if j.Status != job.DeadLetter {
			t.Fatal("status")
		}
		if i > 0 {
			prev := all[i-1]
			if prev.CompletedAt.Before(*j.CompletedAt) || prev.CompletedAt.Equal(*j.CompletedAt) && prev.ID <= j.ID {
				t.Fatal("order")
			}
		}
	}
	if _, _, err := r.DeadLetters(ctx, 101, 0); err != ErrInvalid {
		t.Fatal(err)
	}
}

func TestPostgresReplayRollback(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	r := NewJobs(p)
	c := replaySource(t, p, "original")
	before, err := r.Get(ctx, c.JobID)
	must(t, err)
	history, err := r.Attempts(ctx, c.JobID, 1, 0)
	must(t, err)
	fail := func(call context.Context, repo *Jobs, want error) {
		t.Helper()
		j, created, err := repo.Replay(call, c.JobID, "same")
		if err != want || created || j.ID != "" {
			t.Fatal("unexpected replay result", err)
		}
		var n int
		must(t, p.QueryRow(ctx, "SELECT count(*) FROM replay_requests").Scan(&n))
		if n != 0 || countJobs(t, p) != 1 {
			t.Fatal("partial commit")
		}
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	fail(cancelled, r, context.Canceled)
	closed := anotherPool(t, ctx, dsn)
	closed.Close()
	fail(ctx, NewJobs(closed), ErrDatabase)
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT id FROM jobs FOR UPDATE")
	must(t, err)
	short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	fail(short, r, context.DeadlineExceeded)
	must(t, tx.Rollback(ctx))
	scheduleSQL(t, p, `CREATE FUNCTION fail_replay() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'secret'; END $$`)
	for _, table := range []string{"jobs", "replay_requests", "commit"} {
		trigger := "CREATE TRIGGER fail BEFORE INSERT ON " + table
		if table == "commit" {
			table = "jobs"
			trigger = "CREATE CONSTRAINT TRIGGER fail AFTER INSERT ON jobs DEFERRABLE INITIALLY DEFERRED"
		}
		scheduleSQL(t, p, trigger+" FOR EACH ROW EXECUTE FUNCTION fail_replay()")
		fail(ctx, r, ErrDatabase)
		scheduleSQL(t, p, "DROP TRIGGER fail ON "+table)
	}
	after, err := r.Get(ctx, c.JobID)
	must(t, err)
	attempts, err := r.Attempts(ctx, c.JobID, 1, 0)
	must(t, err)
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(history, attempts) {
		t.Fatal("source changed")
	}
	_, created, err := r.Replay(ctx, c.JobID, "same")
	must(t, err)
	if !created {
		t.Fatal("key left reserved")
	}
}

func TestPostgresReplayUpgrade(t *testing.T) {
	ctx := t.Context()
	p := anotherPool(t, ctx, testdb.Isolated(t, ctx))
	old := fstest.MapFS{}
	for _, file := range []string{"0001_jobs.sql", "0002_submission_identity.sql", "0003_claim_order.sql"} {
		path := "migrations/" + file
		data, err := migrations.ReadFile(path)
		must(t, err)
		old[path] = &fstest.MapFile{Data: data}
	}
	must(t, migrate(ctx, p, old))
	scheduleSQL(t, p, `INSERT INTO recurring_schedules(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,cron_expression,next_run_at)
 VALUES('night','https://example.org','GET','{}',3,10,50,1000,'* * * * *',now());
 INSERT INTO jobs(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status,attempt_count,completed_at,idempotency_key,submission_identity)
 VALUES('old','https://example.org','GET','{}',1,10,50,1000,'dead_letter',1,now(),'old-key','["old","https://example.org","GET",{},0,null,1,10,50,1000]');
 INSERT INTO job_attempts(job_id,attempt_number,worker_id,claim_token,status,completed_at) SELECT id,1,'worker',gen_random_uuid(),'failed',now() FROM jobs`)
	snapshot := func() string {
		var data string
		must(t, p.QueryRow(ctx, `SELECT jsonb_build_array(to_jsonb(j)-'replayed_from_job_id',to_jsonb(a),to_jsonb(s))::text
 FROM jobs j CROSS JOIN job_attempts a CROSS JOIN recurring_schedules s`).Scan(&data))
		return data
	}
	before := snapshot()
	must(t, Migrate(ctx, p))
	must(t, Migrate(ctx, p))
	if before != snapshot() {
		t.Fatal("migration modified records")
	}
	r := NewJobs(p)
	var id string
	must(t, p.QueryRow(ctx, "SELECT id::text FROM jobs").Scan(&id))
	j, err := r.DeadLetter(ctx, id)
	must(t, err)
	again, created, err := r.Submit(ctx, Submission{Task: j.Task, IdempotencyKey: j.IdempotencyKey})
	must(t, err)
	if j.ReplayedFromJobID != nil || created || again.ID != id {
		t.Fatal("legacy identity lost")
	}
	_, created, err = r.Replay(ctx, id, "old-key")
	must(t, err)
	if !created {
		t.Fatal("migration replay")
	}
}
