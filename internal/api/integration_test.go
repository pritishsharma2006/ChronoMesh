package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

func environment(t *testing.T) (*pgxpool.Pool, []http.Handler) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dsn := testdb.Isolated(t, ctx)
	var pool *pgxpool.Pool
	var handlers []http.Handler
	for range 2 {
		p, err := postgres.Open(ctx, dsn, 8)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		if pool == nil {
			pool = p
			if err := postgres.Migrate(ctx, pool); err != nil {
				t.Fatal(err)
			}
		}
		handlers = append(handlers, New(postgres.NewJobs(p), postgres.NewSchedules(p), 5*time.Minute, slog.New(slog.DiscardHandler)))
	}
	return pool, handlers
}

func read[T any](t *testing.T, w *httptest.ResponseRecorder, status int) T {
	t.Helper()
	expect(t, w, status, "")
	for _, s := range []string{"claim_token", "submission_identity", "idempotency_key", "fingerprint"} {
		if strings.Contains(w.Body.String(), s) {
			t.Fatalf("exposed %s", s)
		}
	}
	var result T
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func execSQL(t *testing.T, p *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	tag, err := p.Exec(t.Context(), sql, args...)
	if err != nil || tag.RowsAffected() == 0 {
		t.Fatal("failed to set up database fixture")
	}
}

func TestPostgresAPI(t *testing.T) {
	p, handlers := environment(t)
	h := handlers[0]
	checkInvalid(t, h)
	expect(t, request(h, "POST", base, with(`"payload":{"x":"`+strings.Repeat("x", 1048576-8)+`"}`)), 400, "invalid_request")
	for _, path := range []string{base + "/" + uuid, base + "/" + uuid + "/attempts"} {
		expect(t, request(h, "GET", path, ""), 404, "not_found")
	}
	expect(t, request(h, "POST", base+"/"+uuid+"/cancel", ""), 404, "not_found")
	empty := read[jobList](t, request(h, "GET", base, ""), 200)
	if empty.Jobs == nil || len(empty.Jobs) != 0 || empty.Limit != 20 || empty.Offset != 0 || empty.HasMore {
		t.Fatal("empty list or defaults")
	}

	w := request(h, "POST", base, basic)
	j := read[jobResponse](t, w, 201)
	if w.Header().Get("Location") != base+"/"+j.ID || j.Status != job.Pending || j.CreatedAt.IsZero() || !j.CreatedAt.Equal(j.ScheduledAt) ||
		j.TimeoutMS != 300000 || j.Method != "POST" || j.MaxAttempts != 3 || j.InitialBackoffMS != 1000 || j.MaxBackoffMS != 60000 || j.Priority != 0 || string(j.Payload) != "{}" {
		t.Fatal("immediate defaults")
	}
	path := base + "/" + j.ID
	got := read[jobResponse](t, request(h, "GET", path, ""), 200)
	if got.ID != j.ID || !j.CreatedAt.Equal(got.CreatedAt) {
		t.Fatal("wrong job")
	}
	emptyHistory := read[attemptList](t, request(h, "GET", path+"/attempts", ""), 200)
	if emptyHistory.Attempts == nil || len(emptyHistory.Attempts) != 0 || emptyHistory.HasMore || emptyHistory.Limit != 20 {
		t.Fatal("empty attempts")
	}
	past := read[jobResponse](t, request(h, "POST", base, with(`"scheduled_at":"2001-01-01T00:00:00Z","payload":null`)), 201)
	if past.Status != job.Pending || past.ScheduledAt.Year() != 2001 || string(past.Payload) != "null" {
		t.Fatal("past submission")
	}
	future := read[jobResponse](t, request(h, "POST", base, with(`"scheduled_at":"2099-01-01T01:00:00.123456789+01:00"`)), 201)
	if future.Status != job.Scheduled || future.ScheduledAt.Format(time.RFC3339Nano) != "2099-01-01T00:00:00.123456Z" {
		t.Fatal("future submission")
	}
	filtered := read[jobList](t, request(h, "GET", base+"?status=scheduled&limit=1", ""), 200)
	if len(filtered.Jobs) != 1 || filtered.Jobs[0].ID != future.ID || filtered.HasMore {
		t.Fatal("wrong status filter")
	}
	execSQL(t, p, `INSERT INTO jobs(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status)
 SELECT 'bulk','https://example.org','POST','{}',3,1000,60000,1000,'pending' FROM generate_series(1,101)`)
	w = request(h, "GET", base+"?status=pending&limit=100", "")
	first := read[jobList](t, w, 200)
	second := read[jobList](t, request(h, "GET", base+"?status=pending&limit=100&offset=100", ""), 200)
	if len(first.Jobs) != 100 || !first.HasMore || len(second.Jobs) != 3 || second.HasMore ||
		strings.Contains(w.Body.String(), "payload") || strings.Contains(w.Body.String(), "target_url") {
		t.Fatal("list projection or pagination")
	}
	all := append(first.Jobs, second.Jobs...)
	for i := 1; i < len(all); i++ {
		a, b := all[i-1], all[i]
		if a.CreatedAt.Before(b.CreatedAt) || a.CreatedAt.Equal(b.CreatedAt) && a.ID <= b.ID {
			t.Fatal("unstable order")
		}
	}
	far := read[jobList](t, request(h, "GET", base+"?offset=1000000", ""), 200)
	if far.Jobs == nil || len(far.Jobs) != 0 || far.HasMore {
		t.Fatal("empty page")
	}

	execSQL(t, p, `INSERT INTO job_attempts(job_id,attempt_number,worker_id,claim_token,status,completed_at,http_status,response_excerpt,error_details)
 SELECT $1,n,'test',gen_random_uuid(),'failed',now(),503,'down','retry' FROM generate_series(3,1,-1) AS n`, j.ID)
	execSQL(t, p, "UPDATE jobs SET status='retry_wait' WHERE id=$1", j.ID)
	for _, id := range []string{j.ID, future.ID, past.ID} {
		cancelled := read[jobResponse](t, request(h, "POST", base+"/"+id+"/cancel", ""), 200)
		again := read[jobResponse](t, request(h, "POST", base+"/"+id+"/cancel", ""), 200)
		if cancelled.Status != job.Cancelled || cancelled.CompletedAt == nil || !cancelled.UpdatedAt.Equal(*cancelled.CompletedAt) ||
			again.CompletedAt == nil || !again.CompletedAt.Equal(*cancelled.CompletedAt) || !again.UpdatedAt.Equal(cancelled.UpdatedAt) {
			t.Fatal("unstable cancellation")
		}
	}
	history := read[attemptList](t, request(h, "GET", path+"/attempts?limit=2", ""), 200)
	tail := read[attemptList](t, request(h, "GET", path+"/attempts?limit=2&offset=2", ""), 200)
	if len(history.Attempts) != 2 || !history.HasMore || history.Attempts[0].Number != 1 || history.Attempts[1].Number != 2 ||
		len(tail.Attempts) != 1 || tail.Attempts[0].Number != 3 || tail.HasMore || tail.Attempts[0].Response == nil || *tail.Attempts[0].Response != "down" {
		t.Fatal("history ordering")
	}
	for _, state := range []string{"succeeded", "dead_letter"} {
		j := read[jobResponse](t, request(h, "POST", base, basic), 201)
		execSQL(t, p, `UPDATE jobs SET status=$1,completed_at=now() WHERE id=$2`, state, j.ID)
		expect(t, request(h, "POST", base+"/"+j.ID+"/cancel", ""), 409, "conflict")
	}
}

func TestPostgresErrors(t *testing.T) {
	pool, hs := environment(t)
	// Inject server SQLSTATEs only in this test's private schema.
	exec := `CREATE FUNCTION simulate_failure() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.name = 'offline' THEN
 RAISE EXCEPTION 'secret connection details' USING ERRCODE = '57P03';
 END IF;
 RAISE EXCEPTION 'secret internal failure';
 END;
 $$;
 CREATE TRIGGER simulate_failure BEFORE INSERT ON jobs
 FOR EACH ROW EXECUTE FUNCTION simulate_failure();`
	if _, err := pool.Exec(t.Context(), exec); err != nil {
		t.Fatal("failure fixture")
	}
	for _, tc := range []struct {
		name   string
		status int
		code   string
	}{{"offline", 503, "database_unavailable"}, {"unexpected", 500, "internal_error"}} {
		w := request(hs[0], "POST", base, strings.Replace(basic, "demo", tc.name, 1))
		expect(t, w, tc.status, tc.code)
		if strings.Contains(w.Body.String(), "secret") {
			t.Fatal("raw server error exposed")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := postgres.NewJobs(pool).Get(ctx, uuid)
	if err != context.Canceled {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

func TestPostgresIdempotency(t *testing.T) {
	pool, hs := environment(t)
	h := hs[0]
	submit := func(body, key string) *httptest.ResponseRecorder { return request(h, "POST", base, body, key) }
	original := read[jobResponse](t, submit(basic, "one"), 201)
	explicit := with(`"method":"POST","priority":0,"max_attempts":3,"payload":{},"initial_backoff_ms":1000,"max_backoff_ms":60000,"timeout_ms":300000`)
	if read[jobResponse](t, submit(explicit, "one"), 200).ID != original.ID {
		t.Fatal("default equivalence")
	}
	for _, body := range []string{strings.Replace(basic, "demo", "other", 1), strings.Replace(basic, "task", "other", 1),
		with(`"method":"PUT"`), with(`"priority":1`), with(`"payload":null`), with(`"scheduled_at":"2000-01-01T00:00:00Z"`),
		with(`"max_attempts":4`), with(`"initial_backoff_ms":10`), with(`"max_backoff_ms":3000`), with(`"timeout_ms":123`)} {
		expect(t, submit(body, "one"), 409, "idempotency_conflict")
	}
	expect(t, submit(with(`"payload":{"z":2,"n":9007199254740993,"z":1.00}`), "exact"), 201, "")
	expect(t, submit(with(`"payload":{ "n":9007199254740993, "z":1e0 }`), "exact"), 200, "")
	expect(t, submit(with(`"payload":{"z":1,"n":9007199254740992}`), "exact"), 409, "idempotency_conflict")
	expect(t, submit(with(`"scheduled_at":"2099-03-01T00:00:00.123456789Z"`), "zone"), 201, "")
	expect(t, submit(with(`"scheduled_at":"2099-03-01T05:30:00.123456+05:30"`), "zone"), 200, "")
	execSQL(t, pool, "UPDATE jobs SET scheduled_at=now()+interval '1 day' WHERE id=$1", original.ID)
	if _, err := pool.Exec(t.Context(), "UPDATE jobs SET submission_identity=NULL WHERE id=$1", original.ID); err == nil {
		t.Fatal("mutable identity")
	}
	expect(t, request(h, "POST", base+"/"+original.ID+"/cancel", ""), 200, "")
	replay := read[jobResponse](t, request(hs[1], "POST", base, basic, "one"), 200)
	if replay.Status != job.Cancelled || replay.ID != original.ID {
		t.Fatal("replay after cancellation")
	}
	execSQL(t, pool, `INSERT INTO jobs(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,status,idempotency_key)
 VALUES('demo','https://example.org/task','POST','{}',3,1000,60000,300000,'pending','legacy')`)
	expect(t, submit(basic, "legacy"), 409, "idempotency_conflict")
}

func burst(hs []http.Handler, path string, body func(int) string, keys ...string) []*httptest.ResponseRecorder {
	start := make(chan struct{})
	results := make(chan *httptest.ResponseRecorder, 16)
	for i := range cap(results) {
		go func() {
			<-start
			results <- request(hs[i%len(hs)], "POST", path, body(i), keys...)
		}()
	}
	close(start)
	out := make([]*httptest.ResponseRecorder, cap(results))
	for i := range out {
		out[i] = <-results
	}
	return out
}

func TestPostgresConcurrency(t *testing.T) {
	pool, hs := environment(t)
	var id string
	for _, key := range []string{"equivalent", "conflicting"} {
		responses := burst(hs, base, func(i int) string {
			if key == "equivalent" {
				return basic
			}
			return with(fmt.Sprintf(`"priority":%d`, i))
		}, key)
		created := 0
		ids := map[string]bool{}
		for _, w := range responses {
			if w.Code == 201 {
				created++
			} else if key == "conflicting" {
				expect(t, w, 409, "idempotency_conflict")
				continue
			} else {
				expect(t, w, 200, "")
			}
			j := read[jobResponse](t, w, w.Code)
			id = j.ID
			ids[id] = true
		}
		var n int
		err := pool.QueryRow(t.Context(), "SELECT count(*) FROM jobs WHERE idempotency_key=$1", key).Scan(&n)
		if err != nil || created != 1 || n != 1 || len(ids) != 1 {
			t.Fatalf("%s: created=%d count=%d ids=%d", key, created, n, len(ids))
		}
	}
	var completion time.Time
	for _, w := range burst(hs, base+"/"+id+"/cancel", func(int) string { return "" }) {
		j := read[jobResponse](t, w, 200)
		if j.Status != job.Cancelled || j.CompletedAt == nil || !completion.IsZero() && !j.CompletedAt.Equal(completion) {
			t.Fatal("cancellation race")
		}
		completion = *j.CompletedAt
	}

	// Hold a competing state change uncommitted until PostgreSQL reports that
	// the cancellation is waiting on this transaction's lock.
	j := read[jobResponse](t, request(hs[0], "POST", base, basic), 201)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal("begin")
	}
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, `UPDATE jobs SET status='running',worker_id='worker',claim_token=$1,
 lease_expires_at=now()+interval '1 minute' WHERE id=$2 AND status='pending'`, uuid, j.ID)
	if err != nil {
		t.Fatal("running fixture")
	}
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- request(hs[1], "POST", base+"/"+j.ID+"/cancel", "") }()
	for {
		var blocked bool
		err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database()
 AND $1=ANY(pg_blocking_pids(pid)))`, int32(tx.Conn().PgConn().PID())).Scan(&blocked)
		if err != nil {
			t.Fatal("cancellation did not block on row lock")
		}
		if blocked {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if tx.Commit(ctx) != nil {
		t.Fatal("commit")
	}
	expect(t, <-result, 409, "conflict")
	current := read[jobResponse](t, request(hs[0], "GET", base+"/"+j.ID, ""), 200)
	if current.Status != job.Running || current.CompletedAt != nil {
		t.Fatal("overwrote running state")
	}
	stored, err := postgres.NewJobs(pool).Get(ctx, j.ID)
	if err != nil || stored.ClaimToken == nil || *stored.ClaimToken != uuid || stored.WorkerID == nil || stored.LeaseExpiresAt == nil {
		t.Fatal("lost ownership")
	}
}
