package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(classify(err))
	}
}

// Each run owns a fresh schema inside a dedicated test database.
func isolated(t *testing.T, ctx context.Context) string {
	raw := os.Getenv("TEST_DATABASE_URL")
	if raw == "" {
		t.Skip("set TEST_DATABASE_URL for PostgreSQL tests")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Path != "/chronomesh_test" || u.Hostname() == "" || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("expected dedicated chronomesh_test database")
	}
	for key := range u.Query() {
		if key != "sslmode" {
			t.Fatal("only sslmode is allowed in test URL")
		}
	}
	admin, err := Open(ctx, raw, 1)
	must(t, err)
	t.Cleanup(admin.Close)
	var db string
	must(t, admin.QueryRow(ctx, "SELECT current_database()").Scan(&db))
	if db != "chronomesh_test" {
		t.Fatal("refusing non-test database")
	}
	schema := "cp02_" + strings.ToLower(rand.Text())
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		must(t, err)
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

func TestPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	dsn := isolated(t, ctx)
	pool, err := Open(ctx, dsn, 6)
	must(t, err)
	defer pool.Close()
	if pool.Config().MaxConns != 6 {
		t.Fatal("wrong pool size")
	}
	// A blocked startup must honor cancellation and leave no lock behind.
	tx, err := pool.Begin(ctx)
	must(t, err)
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLock)
	must(t, err)
	short, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	blocked := Migrate(short, pool)
	stop()
	must(t, tx.Rollback(ctx))
	if !errors.Is(blocked, context.DeadlineExceeded) {
		t.Fatalf("migration lock wait: %v", blocked)
	}
	results := make(chan error, 5)
	for range 5 {
		go func() { results <- Migrate(ctx, pool) }()
	}
	for range 5 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var count int
	must(t, pool.QueryRow(ctx, "SELECT count(*) FROM schema_migrations").Scan(&count))
	if count != 1 {
		t.Fatal("unexpected migration count")
	}
	failed := fstest.MapFS{"migrations/9999_bad.sql": {Data: []byte("CREATE TABLE rollback_probe(id int); SELECT 1/0;")}}
	if migrate(ctx, pool, failed) == nil {
		t.Fatal("invalid migration succeeded")
	}
	var clean bool
	must(t, pool.QueryRow(ctx, "SELECT to_regclass('rollback_probe') IS NULL AND NOT EXISTS(SELECT FROM schema_migrations WHERE version=9999)").Scan(&clean))
	if !clean {
		t.Fatal("failed migration left state behind")
	}
	r := NewJobs(pool)
	missing := "00000000-0000-0000-0000-000000000001"
	if _, err = r.Get(ctx, missing); err != ErrNotFound {
		t.Fatal("expected missing job")
	}
	if _, err = r.Attempts(ctx, missing, 100, 0); err != ErrNotFound {
		t.Fatal("expected missing parent")
	}
	in := example()
	key := "request"
	in.IdempotencyKey = &key
	first, err := r.Create(ctx, in)
	must(t, err)
	if first.ID == "" || first.AttemptCount != 0 || first.WorkerID != nil || first.LeaseExpiresAt != nil || first.ClaimToken != nil || first.CompletedAt != nil || first.CreatedAt.IsZero() || !first.ScheduledAt.Equal(first.CreatedAt) || first.CreatedAt.Location() != time.UTC || first.Status != job.Pending || first.RetryPolicy != in.RetryPolicy {
		t.Fatal("unsafe defaults")
	}
	if page, err := r.Attempts(ctx, first.ID, 100, 0); err != nil || len(page.Attempts) != 0 || page.HasMore {
		t.Fatal("expected empty history")
	}
	if _, err = r.Create(ctx, in); err != ErrConflict {
		t.Fatal("duplicate key")
	}
	in.IdempotencyKey = nil
	in.ID = first.ID
	if _, err = r.Create(ctx, in); err != ErrConflict {
		t.Fatal("duplicate ID")
	}
	pool.Close()
	pool, err = Open(ctx, dsn, 3)
	must(t, err)
	defer pool.Close()
	r = NewJobs(pool)
	got, err := r.Get(ctx, first.ID)
	must(t, err)
	if got.ID != first.ID || got.Name != first.Name || got.IdempotencyKey == nil || *got.IdempotencyKey != key || string(got.Payload) != string(first.Payload) || !got.CreatedAt.Equal(first.CreatedAt) {
		t.Fatal("persistence mismatch")
	}
	future := first.CreatedAt.Add(time.Hour)
	in = example()
	in.Status = job.Scheduled
	in.ScheduledAt = &future
	second, err := r.Create(ctx, in)
	must(t, err)
	if !second.ScheduledAt.Equal(future) {
		t.Fatal("wrong scheduled time")
	}
	_, err = pool.Exec(ctx, "UPDATE jobs SET created_at=$1", first.CreatedAt)
	must(t, err)
	ids := []string{first.ID, second.ID}
	if ids[0] < ids[1] {
		ids[0], ids[1] = ids[1], ids[0]
	}
	for offset, id := range ids {
		page, err := r.List(ctx, ListOptions{Limit: 1, Offset: offset})
		must(t, err)
		if len(page) != 1 || page[0].ID != id {
			t.Fatal("unstable pagination")
		}
	}
	page, err := r.List(ctx, ListOptions{Limit: 100, Status: job.Scheduled})
	must(t, err)
	if len(page) != 1 || page[0].ID != second.ID {
		t.Fatal("wrong status filter")
	}
	testConstraints(t, ctx, pool, first.ID, missing)
}

func testConstraints(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, missing string) {
	reject := func(t *testing.T, code, sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != code {
			t.Fatalf("expected SQLSTATE %s for %s", code, sql)
		}
	}
	for _, change := range []string{"status='invalid'", "status='running'", "worker_id='stray'", "claim_token=gen_random_uuid()", "lease_expires_at=now()", "status='succeeded'", "completed_at=now()", "max_attempts=0", "attempt_count=-1", "attempt_count=max_attempts+1", "timeout_ms=0", "initial_backoff_ms=0", "max_backoff_ms=1", "last_error=repeat('x',4097)", "occurrence_at=now()"} {
		reject(t, "23514", "UPDATE jobs SET "+change+" WHERE id=$1", id)
	}
	const attempt = `INSERT INTO job_attempts(job_id,attempt_number,worker_id,claim_token,status) VALUES ($1,$2,'w',gen_random_uuid(),'running')`
	reject(t, "23503", attempt, missing, 1)
	reject(t, "23514", attempt, id, 0)
	reject(t, "23514", attempt, id, 101)
	for _, n := range []int{2, 1} {
		_, err := pool.Exec(ctx, attempt, id, n)
		must(t, err)
	}
	reject(t, "23505", attempt, id, 1)
	for _, change := range []string{"status='invalid',completed_at=now()", "status='failed'", "completed_at=now()", "http_status=600", "http_status=99", "response_excerpt=repeat('x',8193)", "error_details=repeat('x',4097)"} {
		reject(t, "23514", "UPDATE job_attempts SET "+change)
	}
	_, err := pool.Exec(ctx, "UPDATE job_attempts SET status='failed',completed_at=now(),http_status=503,error_details='retry' WHERE attempt_number=1")
	must(t, err)
	r := NewJobs(pool)
	page, err := r.Attempts(ctx, id, 100, 0)
	must(t, err)
	a := page.Attempts
	if len(a) != 2 || a[0].Number != 1 || a[1].Number != 2 || a[0].Status != job.AttemptFailed || a[0].HTTPStatus == nil || *a[0].HTTPStatus != 503 || a[1].CompletedAt != nil {
		t.Fatal("wrong attempt history")
	}
	var schedule string
	must(t, pool.QueryRow(ctx, `INSERT INTO recurring_schedules(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,cron_expression,next_run_at)
 VALUES('daily','https://example.org','POST','{}',3,100,1000,5000,'0 0 * * *',now()) RETURNING id::text`).Scan(&schedule))
	in := example()
	now := time.Now().UTC().Truncate(time.Microsecond)
	in.ScheduleID = &missing
	in.OccurrenceAt = &now
	if _, err = r.Create(ctx, in); err != ErrInvalid {
		t.Fatal("orphan schedule accepted")
	}
	in.ScheduleID = &schedule
	j, err := r.Create(ctx, in)
	must(t, err)
	_, err = pool.Exec(ctx, "UPDATE jobs SET scheduled_at=now()+interval '1 day' WHERE id=$1", j.ID)
	must(t, err)
	reject(t, "23514", "UPDATE jobs SET occurrence_at=occurrence_at+interval '1 day' WHERE id=$1", j.ID)
	if _, err = r.Create(ctx, in); err != ErrConflict {
		t.Fatal("duplicate occurrence")
	}
	t.Run("database bounds", func(t *testing.T) {
		for _, target := range []struct{ table, id string }{{"jobs", id}, {"recurring_schedules", schedule}} {
			// These table names are fixed test fixtures. Bypass Go to exercise both CHECK constraints.
			prefix := "UPDATE " + target.table + " SET "
			attemptsSQL := prefix + "max_attempts=$1 WHERE id=$2"
			for _, n := range []int{1, 100} {
				tag, err := pool.Exec(ctx, attemptsSQL, n, target.id)
				must(t, err)
				if tag.RowsAffected() != 1 {
					t.Fatal("missing bounds fixture")
				}
			}
			for _, n := range []int{0, 101} {
				reject(t, "23514", attemptsSQL, n, target.id)
			}
			payloadSQL := prefix + "payload=to_jsonb(repeat('x',$1)) WHERE id=$2"
			_, err := pool.Exec(ctx, payloadSQL, 1048576-2, target.id)
			must(t, err)
			reject(t, "23514", payloadSQL, 1048577-2, target.id)
		}
	})
	t.Run("submission bounds", func(t *testing.T) { testSubmissionBounds(t, ctx, r) })
	t.Run("attempt pages", func(t *testing.T) { testAttemptPages(t, ctx, pool, missing) })
}

func testSubmissionBounds(t *testing.T, ctx context.Context, r *Jobs) {
	in := example()
	for _, n := range []int32{0, 1, 100, 101} {
		in.MaxAttempts = n
		got, err := r.Create(ctx, in)
		if n == 0 || n == 101 {
			if err != ErrInvalid {
				t.Errorf("max_attempts=%d: expected ErrInvalid, got %v", n, err)
			}
		} else if err != nil || got.MaxAttempts != n {
			t.Errorf("max_attempts=%d: got %d, %v", n, got.MaxAttempts, err)
		}
	}
	in = example()
	in.Payload = jsonString(1048576)
	got, err := r.Create(ctx, in)
	must(t, err)
	if len(got.Payload) != 1048576 {
		t.Fatal("payload did not round-trip at 1 MiB")
	}
	// PostgreSQL removes trailing whitespace. The raw input limit must still apply.
	in.Payload = []byte("{}" + strings.Repeat(" ", 1048577-2))
	if _, err := r.Create(ctx, in); err != ErrInvalid {
		t.Fatalf("oversized input: %v", err)
	}
	// PostgreSQL adds a space after the colon. This exact-size input exceeds the normalized cap.
	in.Payload = []byte(`{"x":"` + strings.Repeat("x", 1048576-8) + `"}`)
	if !in.valid() {
		t.Fatal("expected raw payload to fit")
	}
	if _, err := r.Create(ctx, in); err != ErrInvalid {
		t.Fatalf("oversized normalized JSON: %v", err)
	}
}

func testAttemptPages(t *testing.T, ctx context.Context, pool *pgxpool.Pool, missing string) {
	r := NewJobs(pool)
	in := example()
	in.MaxAttempts = 100
	parent, err := r.Create(ctx, in)
	must(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO job_attempts(job_id,attempt_number,worker_id,claim_token,status,completed_at)
 SELECT $1,n,'w',gen_random_uuid(),'failed',now() FROM generate_series(100,1,-1) AS n`, parent.ID)
	must(t, err)
	for _, tc := range []struct {
		limit, offset, count int
		more                 bool
	}{
		{1, 0, 1, true}, {50, 0, 50, true}, {50, 50, 50, false}, {100, 0, 100, false},
		{100, 99, 1, false}, {1, 100, 0, false}, {1, 1000000, 0, false},
	} {
		page, err := r.Attempts(ctx, parent.ID, tc.limit, tc.offset)
		must(t, err)
		if len(page.Attempts) != tc.count || page.HasMore != tc.more {
			t.Fatalf("limit=%d offset=%d: count=%d HasMore=%t", tc.limit, tc.offset, len(page.Attempts), page.HasMore)
		}
		for i, a := range page.Attempts {
			if int(a.Number) != tc.offset+i+1 || a.JobID != parent.ID {
				t.Fatal("attempt missing or out of order")
			}
		}
	}
	if _, err := r.Attempts(ctx, missing, 1, 100); err != ErrNotFound {
		t.Fatalf("missing job: %v", err)
	}
}
