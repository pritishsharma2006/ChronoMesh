//go:build performance && reliability && linux

package system

import (
	"strconv"
	"time"
)

// Record transitions only for timing-specific experiments. xmin supplies the
// commit timestamp even when a worker has already changed the job again.
const auditSQL = `create table transitions(id uuid,kind text,due timestamptz, original timestamptz);
create function record_transition() returns trigger language plpgsql as $$
begin
 if new.status='pending' and old.status in ('scheduled','retry_wait','running') then
 insert into transitions values(new.id,old.status,coalesce(old.lease_expires_at,old.scheduled_at),new.scheduled_at);
 end if;
 return new;
end$$;
create trigger timing after update on jobs for each row execute function record_transition()`

func (b *bench) verify() {
	if err := check(b.ctx, b.p); err != nil {
		b.Violations++
		b.t.Fatal(err)
	}
	b.Failed = int(number(b.scalar("select count(*)::text from jobs where status='dead_letter'")))
	b.Successful = int(number(b.scalar("select count(*)::text from jobs where status='succeeded'")))
	b.Completed = b.Successful + b.Failed
	b.Attempts = int(number(b.scalar("select count(*)::text from job_attempts")))
	b.mu.Lock()
	defer b.mu.Unlock()
	b.Deliveries = len(b.received)
	expected := b.Accepted
	if b.Name == "schedule" {
		expected += 8
		if b.scalar("select count(distinct schedule_id)::text from jobs") != "8" {
			b.t.Fatal("missing occurrence")
		}
	}
	if b.scalar("select count(*)::text from jobs") != strconv.Itoa(expected) {
		b.t.Fatal("unexpected job count")
	}
	if b.Name == "api" {
		if b.scalar("select count(*)::text from jobs where status='pending'") != strconv.Itoa(expected) || b.Attempts+b.Deliveries != 0 {
			b.t.Fatal("submission mismatch")
		}
	} else if b.Successful != expected || b.Failed != 0 || b.Attempts != b.Deliveries {
		b.Unexpected++
		b.t.Fatal("accounting", expected, b.Successful, b.Failed, b.Attempts, b.Deliveries)
	}
	b.Rate = float64(b.Successful) / b.Seconds
	if b.Name == "sustained" {
		b.Rate = b.Values["windowSuccess"] / b.Values["windowSeconds"]
	}
	transitions := map[string]time.Time{}
	if b.Name == "schedule" || b.Name == "demo" || b.Name == "recovery" {
		rows, e := b.p.Query(b.ctx, "select id::text,kind,due,original,pg_xact_commit_timestamp(xmin) from transitions")
		must(b.t, e)
		var first, last time.Time
		for rows.Next() {
			var id, k string
			var due, original, commit time.Time
			must(b.t, rows.Scan(&id, &k, &due, &original, &commit))
			if commit.Before(due) || (k != "running" && !original.Equal(due)) || !transitions[id].IsZero() {
				b.t.Fatal("bad transition", k)
			}
			transitions[id] = commit
			b.samples.add(k+"Promotion", commit.Sub(due))
			if k == "running" {
				b.samples.add("killExpiry", due.Sub(b.killed))
				if first.IsZero() || due.Before(first) {
					first = due
				}
				if commit.After(last) {
					last = commit
				}
			}
		}
		must(b.t, rows.Err())
		if b.Name == "recovery" {
			if len(transitions) != b.N {
				b.t.Fatal("missing recoveries")
			}
			b.Values["recoveredPerSecond"] = float64(b.N) / last.Sub(first).Seconds()
		}
	}
	rows, e := b.p.Query(b.ctx, `select j.id::text,j.target_url,j.created_at,j.scheduled_at,j.attempt_count,
 pg_xact_commit_timestamp(j.xmin),a.attempt_number,a.started_at,a.status,a.http_status
 from jobs j join job_attempts a on j.id=a.job_id`)
	must(b.t, e)
	var busy time.Duration
	for rows.Next() {
		var id, url, state string
		var created, due, commit, claim time.Time
		var n, total int
		var code *int
		must(b.t, rows.Scan(&id, &url, &created, &due, &total, &commit, &n, &claim, &state, &code))
		path := url[len(b.server.URL):]
		retry := path == "/retry" || path == "/crash"
		key := id + "/" + strconv.Itoa(n)
		d, ok := b.received[key]
		if !ok || retry != (total == 2) || total > 2 || (!retry && total != 1) {
			b.t.Fatal("attempt mismatch", key)
		}
		if path == "/delay" || retry {
			if transitions[id].IsZero() {
				b.t.Fatal("unobserved promotion", path)
			}
		}
		if n == 1 {
			sent := b.sent[id]
			if sent.IsZero() && b.Name != "backlog" && path != "/cron" {
				b.t.Fatal("unaccounted job")
			}
			if !sent.IsZero() {
				b.samples.add("submitClaim", claim.Sub(sent))
				b.samples.add("submitCommit", commit.Sub(sent))
			}
			if path == "/cron" {
				b.samples.add("occurrence", created.Sub(due))
			}
			if !retry || path == "/crash" {
				if path == "/delay" && claim.Before(transitions[id]) {
					b.t.Fatal("claim before promotion")
				}
				if claim.Before(due) {
					b.t.Fatal("premature claim")
				}
				b.samples.add("eligibleClaim", claim.Sub(due))
				if path == "/delay" {
					b.samples.add("delayedClaim", claim.Sub(due))
				}
			}
		}
		if n == 2 {
			if claim.Before(due) || claim.Before(transitions[id]) {
				b.t.Fatal("premature replacement")
			}
			if path == "/crash" {
				b.samples.add("recoveryClaim", claim.Sub(transitions[id]))
				b.samples.add("replacementCommit", commit.Sub(claim))
			} else {
				b.samples.add("retryClaim", claim.Sub(due))
			}
		}
		b.samples.add("claimHTTP", d.start.Sub(claim))
		if path == "/crash" && n == 1 && state != "abandoned" {
			b.t.Fatal("expected abandoned attempt")
		}
		if path == "/retry" && n == 1 && (state != "failed" || code == nil || *code != 503) {
			b.t.Fatal("expected retryable failure")
		}
		if state == "abandoned" && path == "/crash" && n == 1 {
			continue
		}
		if code == nil || (*code != 204 && !(path == "/retry" && n == 1 && *code == 503)) {
			b.t.Fatal("unexpected response")
		}
		b.samples.add("receiver", d.end.Sub(d.start))
		if n == total {
			b.samples.add("responseCommit", commit.Sub(d.end))
			b.samples.add("claimCommit", commit.Sub(claim))
			busy += commit.Sub(claim)
		}
	}
	must(b.t, rows.Err())
	// Only final attempts contribute to busy. Multi-attempt runs and API-only
	// workloads have no comparable fixed-capacity utilization estimate.
	if b.Successful > 0 && b.Attempts == b.Successful {
		utilization := busy.Seconds() / b.Seconds / float64(b.W*b.C)
		b.Utilization = &utilization
	}
	for k, a := range b.samples {
		b.Latency[k] = distribution(a)
	}
}
