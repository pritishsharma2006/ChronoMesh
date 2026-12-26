//go:build performance && reliability && linux

package system

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

//go:embed history.sql
var historySQL string

//go:embed attempts.sql
var attemptsSQL string

// LIMIT 1 favors a nested loop optimized for an early violation. Successful
// fixtures must exhaust the join. Count every violation with the same predicates.
func checkFixture(s *trial) {
	sql, ok := strings.CutSuffix(strings.TrimSpace(invariants), "LIMIT 1")
	if !ok {
		s.t.Fatal("invariant query changed")
	}
	if n := s.scalar("select count(*)::text from (" + sql + ") as issues"); n != "0" {
		s.t.Fatal("fixture violations", n)
	}
}

func fixture(s *trial, n int) {
	s.sql(historySQL, n)
	s.sql(attemptsSQL)
	s.sql(`insert into recurring_schedules(name,target_url,method,payload,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,cron_expression,next_run_at)
 select 'cron','https://example.org','POST','{}',3,200,1000,30000,'0 0 1 1 *',now()-interval '1 hour' from generate_series(1,$1::int)`, n/10)
	for _, table := range []string{"jobs", "job_attempts", "recurring_schedules"} {
		s.sql("analyze " + table)
	}
	checkFixture(s)
}
func databaseTrials(t *testing.T, c benchConfig, summary *strings.Builder) {
	f, e := os.Create("/results/database.jsonl")
	must(t, e)
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, n := range []int{10000, 50000, 100000} {
		if c.Scenario != "repository" {
			if !t.Run(fmt.Sprintf("plans%d", n), func(t *testing.T) {
				s := newTrial(t)
				fixture(s, n)
				plans(s, c.Trials, n, enc)
				checkFixture(s)
				fmt.Fprintln(summary, n, "rows, plans verified", s.scalar("select count(*)::text from job_attempts"), "attempts")
			}) {
				t.FailNow()
			}
		}
		if c.Scenario == "plans" || n == 50000 {
			continue
		}
		for _, clients := range []int{1, 4} {
			for _, batch := range []int{1, 8} {
				if !t.Run(fmt.Sprintf("calls%d-%d-%d", n, clients, batch), func(t *testing.T) {
					s := newTrial(t)
					fixture(s, n)
					repository(s, c.Trials, n, clients, batch, enc, summary)
				}) {
					t.FailNow()
				}
			}
		}
	}
}
func plans(s *trial, repeats, n int, enc *json.Encoder) {
	queries := postgres.PerformanceStatements()
	queries["snapshot"] = observability.PerformanceSnapshot
	queries["sparseExpired"] = queries["expired"]
	queries["idleExpired"] = queries["expired"]
	queries["idleConsistent"] = queries["consistent"]
	for _, name := range []string{"claim", "schedule", "retry", "expired", "consistent", "recover", "dead", "list", "recurring", "snapshot", "sparseExpired", "idleExpired", "idleConsistent"} {
		// Compare the same history with one expired owner and then none.
		switch name {
		case "sparseExpired":
			s.sql("update jobs set lease_expires_at=now()+interval '1 hour' where status='running' and id<>(select id from jobs where status='running' order by lease_expires_at,id limit 1)")
			s.sql("analyze jobs")
		case "idleExpired":
			s.sql("update jobs set lease_expires_at=now()+interval '1 hour' where status='running' and lease_expires_at<=now()")
			s.sql("analyze jobs")
		}
		for i := 0; i <= repeats; i++ {
			tx, e := s.p.Begin(s.ctx)
			must(s.t, e)
			args := []any{32}
			switch name {
			case "dead", "list":
				args = []any{51, 0}
			case "snapshot", "consistent", "idleConsistent":
				args = nil
			case "recover":
				rows, e := tx.Query(s.ctx, queries["expired"], 32)
				must(s.t, e)
				var ids []pgtype.UUID
				for rows.Next() {
					var id pgtype.UUID
					must(s.t, rows.Scan(&id))
					ids = append(ids, id)
				}
				must(s.t, rows.Err())
				if len(ids) != 32 {
					s.t.Fatal("short recovery set")
				}
				args = []any{ids}
			}
			var raw []byte
			e = tx.QueryRow(s.ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+queries[name], args...).Scan(&raw)
			must(s.t, tx.Rollback(s.ctx))
			must(s.t, e)
			if i == 0 {
				continue
			}
			var docs []map[string]any
			must(s.t, json.Unmarshal(raw, &docs))
			doc := docs[0]
			must(s.t, enc.Encode(map[string]any{"Name": name, "N": n, "Trial": i, "Planning": doc["Planning Time"], "Execution": doc["Execution Time"], "Nodes": nodes(doc["Plan"].(map[string]any))}))
		}
	}
}
func nodes(node map[string]any) [][]any {
	var row []any
	for _, k := range []string{"Node Type", "Relation Name", "Index Name", "Actual Rows", "Actual Loops", "Rows Removed by Filter", "Rows Removed by Join Filter", "Shared Hit Blocks", "Shared Read Blocks", "Shared Dirtied Blocks", "Sort Method", "Actual Total Time"} {
		row = append(row, node[k])
	}
	result := [][]any{row}
	children, _ := node["Plans"].([]any)
	for _, child := range children {
		result = append(result, nodes(child.(map[string]any))...)
	}
	return result
}

type action func() error

func operations(s *trial, batch, index int) map[string]action {
	p := pool(s.t, s.ctx, s.dsn)
	jobs := postgres.NewJobs(p)
	sched := postgres.NewSchedules(p)
	ctx := s.ctx
	id := s.scalar("select id::text from jobs where status='dead_letter' limit 1")
	key := fmt.Sprintf("replay-%d", index)
	_, _, e := jobs.Replay(ctx, id, key)
	must(s.t, e)
	in := postgres.Submission{Task: job.Task{Name: "load", TargetURL: "https://example.org", Method: "POST", Payload: []byte("{}"), TimeoutMS: 30000, RetryPolicy: job.RetryPolicy{MaxAttempts: 3, InitialBackoffMS: 100, MaxBackoffMS: 200}}}
	var claims []postgres.ClaimedJob
	var retry postgres.ClaimedJob
	requireCount := func(want int) func(int64, error) error {
		return func(n int64, e error) error {
			if e == nil && int(n) != want {
				return fmt.Errorf("got %d rows, want %d", n, want)
			}
			return e
		}
	}
	count := requireCount(batch)
	single := requireCount(1)
	return map[string]action{
		"submit": func() error { _, _, e := jobs.Submit(ctx, in); return e },
		"get":    func() error { _, e := jobs.Get(ctx, id); return e },
		"list":   func() error { _, _, e := jobs.Summaries(ctx, postgres.ListOptions{Limit: 50}); return e },
		"claim": func() error {
			var e error
			claims, e = jobs.Claim(ctx, key, batch, time.Minute)
			return count(int64(len(claims)), e)
		},
		"renew":   func() error { _, e := jobs.RenewLease(ctx, claims[0], time.Minute); return e },
		"success": func() error { return jobs.Complete(ctx, claims[0], job.ExecutionResult{HTTPStatus: 204}) },
		"single": func() error {
			var e error
			claims, e = jobs.Claim(ctx, key, 1, time.Minute)
			return single(int64(len(claims)), e)
		},
		"prepare": func() error {
			c, e := jobs.Claim(ctx, key, 1, time.Minute)
			if e == nil && len(c) == 1 {
				retry = c[0]
			}
			return single(int64(len(c)), e)
		},
		"failure": func() error {
			return jobs.Complete(ctx, retry, job.ExecutionResult{HTTPStatus: 503, Failure: job.HTTPStatus})
		},
		"schedule": func() error { return count(sched.PromoteDue(ctx, batch)) },
		"retry":    func() error { return count(sched.PromoteDueRetries(ctx, batch)) },
		"expired":  func() error { x, e := sched.RecoverExpiredJobs(ctx, batch); return count(int64(x.Recovered), e) },
		"recurring": func() error {
			result, e := sched.MaterializeDue(ctx, batch)
			if result.Disabled != 0 {
				return fmt.Errorf("disabled benchmark schedule")
			}
			return e
		},
		"dead": func() error { _, _, e := jobs.DeadLetters(ctx, 50, 0); return e },
		"replay": func() error {
			_, created, e := jobs.Replay(ctx, id, key)
			if created {
				return fmt.Errorf("duplicate replay")
			}
			return e
		},
		"snapshot": func() error { return observability.MeasureSnapshot(ctx, p) },
	}
}

func repository(s *trial, repeats, n, clients, batch int, enc *json.Encoder, out *strings.Builder) {
	ops := make([]map[string]action, clients)
	for i := range clients {
		ops[i] = operations(s, batch, i)
	}
	// Each operation has one untimed warm-up wave. Separate preparation claims
	// keep ownership validation and row locking inside the real repository.
	for _, name := range []string{"submit", "get", "list", "claim", "renew", "success", "failure", "schedule", "retry", "expired", "recurring", "dead", "replay", "snapshot"} {
		var all []float64
		before := s.scalar("select count(*)::text from jobs where schedule_id is not null")
		for i := 0; i <= repeats; i++ {
			if name == "renew" || name == "success" || name == "failure" {
				for _, op := range ops {
					if name == "failure" {
						must(s.t, op["prepare"]())
					} else {
						must(s.t, op["single"]())
					}
				}
			}
			var a, z runtime.MemStats
			times := make([]float64, clients)
			errs := make([]error, clients)
			gate := make(chan struct{})
			var wg sync.WaitGroup
			for j := range clients {
				wg.Go(func() {
					<-gate
					start := time.Now()
					errs[j] = ops[j][name]()
					times[j] = float64(time.Since(start)) / 1e6
				})
			}
			runtime.ReadMemStats(&a)
			close(gate)
			wg.Wait()
			runtime.ReadMemStats(&z)
			for _, e := range errs {
				must(s.t, e)
			}
			if i == 0 {
				continue
			}
			all = append(all, times...)
			must(s.t, enc.Encode(map[string]any{"Name": name, "N": n, "Pools": clients, "Batch": batch, "Trial": i, "MS": times, "Bytes": (z.TotalAlloc - a.TotalAlloc) / uint64(clients), "Allocs": (z.Mallocs - a.Mallocs) / uint64(clients)}))
		}
		checkFixture(s)
		if name == "recurring" && before == s.scalar("select count(*)::text from jobs where schedule_id is not null") {
			s.t.Fatal("no recurring jobs created")
		}
		if len(all) > 0 {
			fmt.Fprintf(out, "%d rows %d pools batch %d %s median %.3f ms\n", n, clients, batch, name, distribution(all)[3])
		}
	}
}
