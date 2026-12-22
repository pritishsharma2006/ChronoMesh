package postgres

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

func TestPostgresClaimRollback(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		deferred   bool
		want       error
	}{
		{"insert", "RAISE EXCEPTION 'private failure';", false, ErrDatabase},
		{"suppressed", "RETURN NULL;", false, ErrDatabase},
		{"duplicate", `IF pg_trigger_depth()=1 THEN
 INSERT INTO job_attempts(job_id,attempt_number,worker_id,claim_token,status)
 VALUES(NEW.job_id,NEW.attempt_number,NEW.worker_id,NEW.claim_token,'running');
 END IF;`, false, ErrConflict},
		{"commit", "RAISE EXCEPTION 'private deferred failure';", true, ErrDatabase},
		{"deadline", "PERFORM pg_sleep(0.5);", false, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, p, _ := scheduleFixture(t)
			r := NewJobs(p)
			seedQueue(t, p, 3)
			before, err := r.List(ctx, ListOptions{Limit: 3})
			must(t, err)
			// Only one member of the selected batch fails.
			scheduleSQL(t, p, `CREATE FUNCTION fail_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF (SELECT name FROM jobs WHERE id=NEW.job_id)='2' THEN
 `+tc.body+`
 END IF;
 RETURN NEW;
 END $$`)
			trigger := "CREATE TRIGGER fail_insert BEFORE INSERT ON job_attempts"
			if tc.deferred {
				trigger = "CREATE CONSTRAINT TRIGGER fail_insert AFTER INSERT ON job_attempts DEFERRABLE INITIALLY DEFERRED"
			}
			scheduleSQL(t, p, trigger+" FOR EACH ROW EXECUTE FUNCTION fail_attempt()")
			callCtx := ctx
			if tc.want == context.DeadlineExceeded {
				var cancel context.CancelFunc
				callCtx, cancel = context.WithTimeout(ctx, 100*time.Millisecond)
				defer cancel()
			}
			got, err := r.Claim(callCtx, "worker", 3, time.Minute)
			if err != tc.want || got != nil {
				t.Fatalf("returned %d claims with %v, want none with %v", len(got), err, tc.want)
			}
			// DDL waits for any interrupted statement to leave the transaction.
			_, err = p.Exec(ctx, "DROP TRIGGER fail_insert ON job_attempts")
			must(t, err)
			after, err := r.List(ctx, ListOptions{Limit: 3})
			must(t, err)
			var attempts int
			must(t, p.QueryRow(ctx, "SELECT count(*) FROM job_attempts").Scan(&attempts))
			if !reflect.DeepEqual(before, after) || attempts != 0 {
				t.Fatal("partial ownership, attempt or timestamp changes")
			}
			if len(claimBatch(t, ctx, r, 3, time.Minute)) != 3 {
				t.Fatal("batch cannot be claimed after rollback")
			}
		})
	}
}

// Wait for a specific backend to have a waiter, without guessing at timings.
func blockedBy(t *testing.T, ctx context.Context, p *pgxpool.Pool, pid int32) int32 {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		var waiter int32
		err := p.QueryRow(ctx, `SELECT COALESCE((SELECT pid FROM pg_stat_activity
 WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)) LIMIT 1),0)`, pid).Scan(&waiter)
		if err != nil {
			t.Fatal("did not observe expected lock wait")
		}
		if waiter != 0 {
			return waiter
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type claimResult struct {
	batch []ClaimedJob
	err   error
}

func startClaim(ctx context.Context, r *Jobs) <-chan claimResult {
	result := make(chan claimResult, 1)
	go func() {
		got, err := r.Claim(ctx, "worker", 1, time.Minute)
		result <- claimResult{got, err}
	}()
	return result
}

func TestPostgresClaimClock(t *testing.T) {
	ctx, p, _ := scheduleFixture(t)
	seedQueue(t, p, 1)
	// SKIP LOCKED skips row locks only. Hold a table lock to make the
	// transaction and selection timestamps observably older than the claim.
	tx, err := p.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")
	must(t, err)
	result := startClaim(ctx, NewJobs(p))
	blockedBy(t, ctx, p, int32(tx.Conn().PgConn().PID()))
	earliest := databaseTime(t, p)
	must(t, tx.Commit(ctx))
	got := <-result
	if got.err != nil || len(got.batch) != 1 || got.batch[0].StartedAt.Before(earliest) ||
		!got.batch[0].LeaseExpiresAt.Equal(got.batch[0].StartedAt.Add(time.Minute)) {
		t.Fatal("claim used a stale timestamp")
	}
}

func TestPostgresClaimCancellation(t *testing.T) {
	for _, first := range []string{"cancel", "claim"} {
		t.Run(first, func(t *testing.T) {
			ctx, p, dsn := scheduleFixture(t)
			r := NewJobs(p)
			other := NewJobs(anotherPool(t, ctx, dsn))
			j, err := r.Create(ctx, example())
			must(t, err)
			// Pause the first writer after it locks the job but before commit.
			scheduleSQL(t, p, `CREATE FUNCTION hold_writer() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(),0));
 RETURN NEW;
 END $$;
 CREATE TRIGGER wait_writer AFTER UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION hold_writer()`)
			gate, err := p.Begin(ctx)
			must(t, err)
			defer gate.Rollback(ctx)
			_, err = gate.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_schema(),0))")
			must(t, err)
			pid := int32(gate.Conn().PgConn().PID())
			cancelled := make(chan error, 1)
			cancelJob := func() { _, err := other.Cancel(ctx, j.ID); cancelled <- err }
			if first == "cancel" {
				go cancelJob()
				blockedBy(t, ctx, p, pid)
				if len(claimBatch(t, ctx, r, 1, time.Minute)) != 0 {
					t.Fatal("claimed locked job")
				}
				must(t, gate.Commit(ctx))
				must(t, <-cancelled)
				if len(claimBatch(t, ctx, r, 1, time.Minute)) != 0 {
					t.Fatal("claimed cancelled job")
				}
				current, err := r.Get(ctx, j.ID)
				must(t, err)
				page, err := r.Attempts(ctx, j.ID, 1, 0)
				must(t, err)
				if current.Status != job.Cancelled || current.AttemptCount != 0 || current.ClaimToken != nil || len(page.Attempts) != 0 {
					t.Fatal("cancellation failed to exclude claim")
				}
				return
			}
			result := startClaim(ctx, r)
			owner := blockedBy(t, ctx, p, pid)
			go cancelJob()
			blockedBy(t, ctx, p, owner)
			must(t, gate.Commit(ctx))
			got := <-result
			if got.err != nil || len(got.batch) != 1 || <-cancelled != ErrConflict {
				t.Fatal("expected claim and cancellation conflict")
			}
			current, err := r.Get(ctx, j.ID)
			must(t, err)
			if current.Status != job.Running || current.AttemptCount != 1 || current.ClaimToken == nil || *current.ClaimToken != got.batch[0].ClaimToken {
				t.Fatal("cancellation overwrote ownership")
			}
		})
	}
}
