package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

func scheduleFixture(t *testing.T) (context.Context, *pgxpool.Pool, string) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(stop)
	dsn := testdb.Isolated(t, ctx)
	p := anotherPool(t, ctx, dsn)
	must(t, Migrate(ctx, p))
	return ctx, p, dsn
}

func anotherPool(t *testing.T, ctx context.Context, dsn string) *pgxpool.Pool {
	t.Helper()
	p, err := Open(ctx, dsn, 4)
	must(t, err)
	t.Cleanup(p.Close)
	return p
}

func scheduleSQL(t *testing.T, p *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	_, err := p.Exec(t.Context(), sql, args...)
	must(t, err)
}

func countJobs(t *testing.T, p *pgxpool.Pool) int {
	t.Helper()
	var n int
	must(t, p.QueryRow(t.Context(), "SELECT count(*) FROM jobs").Scan(&n))
	return n
}

func dueSchedule(t *testing.T, p *pgxpool.Pool, name string, when time.Time) job.RecurringSchedule {
	t.Helper()
	task := example().Task
	task.Name = name
	s, err := NewSchedules(p).Create(t.Context(), task, "* * * * *")
	must(t, err)
	scheduleSQL(t, p, "UPDATE recurring_schedules SET next_run_at=$2 WHERE id=$1", s.ID, when)
	s.NextRunAt = when
	return s
}

func TestPostgresPromotion(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	jobs := NewJobs(p)
	schedules := NewSchedules(p)
	key := "unchanged"
	immediate, _, err := jobs.Submit(ctx, Submission{Task: example().Task})
	must(t, err)
	future := time.Date(2099, 5, 6, 7, 8, 0, 0, time.UTC)
	in := Submission{Task: example().Task, ScheduledAt: &future, IdempotencyKey: &key}
	delayed, _, err := jobs.Submit(ctx, in)
	must(t, err)
	another, _, err := jobs.Submit(ctx, Submission{Task: example().Task, ScheduledAt: &future})
	must(t, err)
	due := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	scheduleSQL(t, p, "UPDATE jobs SET scheduled_at=$2,attempt_count=1,updated_at=$2 WHERE id=$1", delayed.ID, due)
	for i := range 2 {
		j := example()
		j.ID = fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1)
		later := due.Add(time.Hour)
		j.Status = job.Scheduled
		j.ScheduledAt = &later
		_, err = jobs.Create(ctx, j)
		must(t, err)
	}
	n, err := schedules.PromoteDue(ctx, 2)
	must(t, err)
	if n != 2 {
		t.Fatalf("promoted %d", n)
	}
	for i, status := range []job.JobStatus{job.Pending, job.Scheduled} {
		j, err := jobs.Get(ctx, fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1))
		must(t, err)
		if j.Status != status {
			t.Fatal("tie ordering")
		}
	}
	replay, created, err := jobs.Submit(ctx, in)
	must(t, err)
	if created || replay.ID != delayed.ID || replay.Status != job.Pending || !replay.ScheduledAt.Equal(due) ||
		!replay.UpdatedAt.After(due) || replay.AttemptCount != 1 || replay.RetryPolicy != delayed.RetryPolicy ||
		replay.WorkerID != nil || replay.LeaseExpiresAt != nil || replay.ClaimToken != nil {
		t.Fatal("promotion corrupted job")
	}
	for _, original := range []job.Job{immediate, another} {
		got, err := jobs.Get(ctx, original.ID)
		must(t, err)
		if !reflect.DeepEqual(original, got) {
			t.Fatalf("%s job changed", original.Status)
		}
	}
	n, err = schedules.PromoteDue(ctx, 100)
	must(t, err)
	if n != 1 {
		t.Fatal("unexpected remaining batch")
	}
	for _, state := range []string{"retry_wait", "cancelled", "succeeded", "dead_letter", "running"} {
		j, err := jobs.Create(ctx, example())
		must(t, err)
		scheduleSQL(t, p, `UPDATE jobs SET status=$2,scheduled_at=$3,updated_at=$3,
 completed_at=CASE WHEN $2 IN ('cancelled','succeeded','dead_letter') THEN now() END,
 worker_id=CASE WHEN $2='running' THEN 'worker' END,
 claim_token=CASE WHEN $2='running' THEN gen_random_uuid() END,
 lease_expires_at=CASE WHEN $2='running' THEN now() END WHERE id=$1`, j.ID, state, due)
	}
	n, err = schedules.PromoteDue(ctx, 1000)
	must(t, err)
	if n != 0 {
		t.Fatal("promoted ineligible job")
	}
	for _, bad := range []int{-1, 0, 1001} {
		if _, err := schedules.PromoteDue(ctx, bad); err != ErrInvalid {
			t.Fatal("accepted promotion limit")
		}
		if _, err := schedules.MaterializeDue(ctx, bad); err != ErrInvalid {
			t.Fatal("accepted materialization limit")
		}
	}
}

func TestPostgresCatchUp(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	store := NewSchedules(p)
	task := example().Task
	task.Payload = json.RawMessage(`{"number":9007199254740993}`)
	s, err := store.Create(ctx, task, "0 0 1 1 *")
	must(t, err)
	want, err := scheduler.Next(s.CronExpression, s.CreatedAt)
	must(t, err)
	if !s.NextRunAt.Equal(want) || !s.Enabled || s.LastRunAt != nil {
		t.Fatal("initial schedule reference")
	}
	res, err := store.MaterializeDue(ctx, 10)
	must(t, err)
	if res.Created != 0 || countJobs(t, p) != 0 {
		t.Fatal("early occurrence")
	}
	start := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	scheduleSQL(t, p, "UPDATE recurring_schedules SET next_run_at=$2 WHERE id=$1", s.ID, start)
	for i := range 3 {
		if i == 1 {
			p.Close()
			p = anotherPool(t, ctx, dsn)
			store = NewSchedules(p)
		}
		res, err = store.MaterializeDue(ctx, 100)
		must(t, err)
		if res.Created != 1 || countJobs(t, p) != i+1 {
			t.Fatal("expected one missed occurrence per pass")
		}
		current, err := store.Get(ctx, s.ID)
		must(t, err)
		occurrence := start.AddDate(i, 0, 0)
		if current.LastRunAt == nil || !current.LastRunAt.Equal(occurrence) || !current.NextRunAt.Equal(occurrence.AddDate(1, 0, 0)) {
			t.Fatal("skipped occurrence")
		}
		var id string
		must(t, p.QueryRow(ctx, "SELECT id::text FROM jobs WHERE schedule_id=$1 AND occurrence_at=$2", s.ID, occurrence).Scan(&id))
		j, err := NewJobs(p).Get(ctx, id)
		must(t, err)
		if j.Status != job.Pending || j.IdempotencyKey != nil || j.ScheduleID == nil || *j.ScheduleID != s.ID ||
			j.OccurrenceAt == nil || !j.OccurrenceAt.Equal(occurrence) || !j.ScheduledAt.Equal(occurrence) ||
			j.AttemptCount != 0 || !reflect.DeepEqual(j.Task, s.Task) {
			t.Fatal("wrong occurrence or task")
		}
	}
	// Simulate an existing occurrence whose job has already been cancelled.
	var id string
	must(t, p.QueryRow(ctx, "SELECT id::text FROM jobs WHERE occurrence_at=$1", start).Scan(&id))
	_, err = NewJobs(p).Cancel(ctx, id)
	must(t, err)
	scheduleSQL(t, p, "UPDATE recurring_schedules SET next_run_at=$2 WHERE id=$1", s.ID, start)
	res, err = store.MaterializeDue(ctx, 1)
	must(t, err)
	current, err := store.Get(ctx, s.ID)
	must(t, err)
	if res.Existing != 1 || !current.NextRunAt.Equal(start.AddDate(1, 0, 0)) || countJobs(t, p) != 3 {
		t.Fatal("verified replay failed")
	}
	off, err := store.Disable(ctx, s.ID)
	must(t, err)
	again, err := store.Disable(ctx, s.ID)
	must(t, err)
	if off.Enabled || !reflect.DeepEqual(off, again) {
		t.Fatal("disable changed twice")
	}
	res, err = store.MaterializeDue(ctx, 1)
	must(t, err)
	original, err := NewJobs(p).Get(ctx, id)
	must(t, err)
	if res.Created != 0 || countJobs(t, p) != 3 || original.Status != job.Cancelled {
		t.Fatal("disable or replay changed independent job")
	}
}

func TestPostgresSchedulingFailures(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	r := NewSchedules(p)
	past := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	bad := dueSchedule(t, p, "bad", past)
	badTask := dueSchedule(t, p, "invalid-task", past.Add(time.Minute))
	a := dueSchedule(t, p, "insert-error", past.Add(2*time.Minute))
	b := dueSchedule(t, p, "update-error", past.Add(3*time.Minute))
	good := dueSchedule(t, p, "good", past.Add(4*time.Minute))
	scheduleSQL(t, p, "UPDATE recurring_schedules SET cron_expression='invalid' WHERE id=$1", bad.ID)
	scheduleSQL(t, p, "UPDATE recurring_schedules SET method='TRACE' WHERE id=$1", badTask.ID)
	for _, s := range []job.RecurringSchedule{bad, badTask} {
		stats, err := r.MaterializeDue(ctx, 1)
		must(t, err)
		got, err := r.Get(ctx, s.ID)
		must(t, err)
		if stats.Disabled != 1 || stats.FirstDisabledID != s.ID || got.Enabled || !got.NextRunAt.Equal(s.NextRunAt) {
			t.Fatal("invalid row blocked the batch")
		}
	}
	scheduleSQL(t, p, `CREATE FUNCTION fail_write() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'test failure'; END; $$;
 CREATE TRIGGER fail_insert BEFORE INSERT ON jobs FOR EACH ROW
 WHEN (NEW.name='insert-error') EXECUTE FUNCTION fail_write();
 CREATE TRIGGER fail_advance BEFORE UPDATE OF next_run_at ON recurring_schedules FOR EACH ROW
 WHEN (NEW.name='update-error') EXECUTE FUNCTION fail_write();`)
	stats, err := r.MaterializeDue(ctx, 100)
	if err != ErrDatabase || stats.Created != 1 || countJobs(t, p) != 1 {
		t.Fatalf("partial or missing commits: %+v %v", stats, err)
	}
	for _, s := range []job.RecurringSchedule{a, b} {
		got, err := r.Get(ctx, s.ID)
		must(t, err)
		if !got.Enabled || got.LastRunAt != nil || !got.NextRunAt.Equal(s.NextRunAt) {
			t.Fatal("advanced on database error")
		}
	}
	scheduleSQL(t, p, `DROP TRIGGER fail_insert ON jobs; DROP TRIGGER fail_advance ON recurring_schedules`)
	stats, err = r.MaterializeDue(ctx, 2)
	must(t, err)
	if stats.Created != 2 || countJobs(t, p) != 3 {
		t.Fatal("failed to recover")
	}
	// An occurrence key alone cannot excuse an inconsistent task.
	scheduleSQL(t, p, "UPDATE jobs SET name='different' WHERE schedule_id=$1", good.ID)
	scheduleSQL(t, p, "UPDATE recurring_schedules SET enabled=false WHERE id IN ($1,$2)", a.ID, b.ID)
	scheduleSQL(t, p, "UPDATE recurring_schedules SET next_run_at=$2 WHERE id=$1", good.ID, good.NextRunAt)
	stats, err = r.MaterializeDue(ctx, 1)
	must(t, err)
	if stats.Disabled != 1 || stats.Existing != 0 || stats.Created != 0 {
		t.Fatal("accepted mismatched occurrence")
	}
}

func TestPostgresSchedulingConcurrency(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	other := anotherPool(t, ctx, dsn)
	stores := []*Schedules{NewSchedules(p), NewSchedules(other)}
	scheduleSQL(t, p, `INSERT INTO jobs(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status,scheduled_at)
 SELECT 'delayed','https://example.org','POST','{}',3,1,2,1000,'scheduled',now()-interval '1 day' FROM generate_series(1,20);
 INSERT INTO recurring_schedules(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,cron_expression,next_run_at)
 SELECT 'yearly','https://example.org','POST','{}',3,1,2,1000,'0 0 1 1 *',date_trunc('year',now()) FROM generate_series(1,20)`)
	type report struct {
		promoted int64
		result   scheduler.Result
		err      error
	}
	start := make(chan struct{})
	results := make(chan report, 2)
	for _, r := range stores {
		go func() {
			<-start
			n, err := r.PromoteDue(ctx, 20)
			if err != nil {
				results <- report{err: err}
				return
			}
			stats, err := r.MaterializeDue(ctx, 20)
			results <- report{n, stats, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	must(t, a.err)
	must(t, b.err)
	if a.promoted+b.promoted != 20 || a.result.Created+b.result.Created != 20 || countJobs(t, p) != 40 {
		t.Fatalf("unexpected totals: %+v %+v", a, b)
	}
	var n int
	must(t, p.QueryRow(ctx, `SELECT count(*) FROM recurring_schedules s WHERE next_run_at>now()
 AND (SELECT count(*) FROM jobs WHERE schedule_id=s.id AND occurrence_at=s.last_run_at)=1`).Scan(&n))
	if n != 20 {
		t.Fatalf("%d schedules correctly advanced", n)
	}
	more, err := stores[0].PromoteDue(ctx, 20)
	must(t, err)
	if more != 0 {
		t.Fatal("promoted twice")
	}
}

func TestPostgresSchedulingLocks(t *testing.T) {
	ctx, p, dsn := scheduleFixture(t)
	other := anotherPool(t, ctx, dsn)
	store := NewSchedules(other)
	past := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	in := example()
	in.ScheduledAt = &past
	in.Status = job.Scheduled
	j, err := NewJobs(p).Create(ctx, in)
	must(t, err)
	s := dueSchedule(t, p, "disable first", past)
	// Keep both writes uncommitted. Pollers must skip locked rows.
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "UPDATE jobs SET status='cancelled',completed_at=now() WHERE id=$1", j.ID)
	must(t, err)
	_, err = tx.Exec(ctx, "UPDATE recurring_schedules SET enabled=false WHERE id=$1", s.ID)
	must(t, err)
	n, err := store.PromoteDue(ctx, 1)
	must(t, err)
	res, err := store.MaterializeDue(ctx, 1)
	must(t, err)
	if n != 0 || res.Created != 0 {
		t.Fatal("overwrote uncommitted state")
	}
	must(t, tx.Commit(ctx))
	n, err = store.PromoteDue(ctx, 1)
	must(t, err)
	res, err = store.MaterializeDue(ctx, 1)
	must(t, err)
	current, err := NewJobs(other).Get(ctx, j.ID)
	must(t, err)
	if current.Status != job.Cancelled || n != 0 || res.Created != 0 {
		t.Fatal("overwrote cancellation or disable")
	}

	// Take the materializer's lock first. An actual Disable call waits, then
	// disables even though the next backlog occurrence would already be due.
	s = dueSchedule(t, p, "materialize first", past)
	tx2, err := p.Begin(ctx)
	must(t, err)
	defer tx2.Rollback(ctx)
	var c candidate
	must(t, tx2.QueryRow(ctx, candidatesSQL, 1).Scan(&c.ID, &c.Due))
	outcome, err := materialize(ctx, tx2, c)
	must(t, err)
	if outcome != inserted {
		t.Fatal("expected insertion")
	}
	done := make(chan error, 1)
	go func() { _, err := store.Disable(ctx, s.ID); done <- err }()
	for {
		var waiting bool
		must(t, p.QueryRow(ctx, `SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database()
 AND $1=ANY(pg_blocking_pids(pid)))`, int32(tx2.Conn().PgConn().PID())).Scan(&waiting))
		if waiting {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	must(t, tx2.Commit(ctx))
	must(t, <-done)
	res, err = store.MaterializeDue(ctx, 10)
	must(t, err)
	off, err := store.Get(ctx, s.ID)
	must(t, err)
	if off.Enabled || off.LastRunAt == nil || !off.LastRunAt.Equal(past) || res.Created != 0 || countJobs(t, p) != 2 {
		t.Fatal("disable lost a job or allowed later work")
	}
}

func TestPostgresSchedulingIndexes(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	// Tiny fixtures favor sequential scans. Check that the production predicates
	// and sort keys admit the intended indexes, independent of fixture size.
	_, err = tx.Exec(ctx, "SET LOCAL enable_seqscan=off")
	must(t, err)
	for _, tc := range []struct{ query, index string }{{promoteSQL, "jobs_due"}, {candidatesSQL, "schedules_due"}} {
		rows, err := tx.Query(ctx, "EXPLAIN "+tc.query, 100)
		must(t, err)
		plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
		must(t, err)
		if !strings.Contains(strings.Join(plan, " "), tc.index) {
			t.Fatalf("missing %s: %v", tc.index, plan)
		}
	}
}
