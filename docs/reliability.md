# Reliability verification

## Running the tests

Use Go 1.26.12. The [standard development checks](../README.md#development-checks)
include a short eight-pool lifecycle race, a lost completion acknowledgement,
worker shutdown and transport regressions, and the fuzz seed corpora. Existing
CI supplies PostgreSQL 17 and Redis 7. Locally follow the
[isolated service instructions](../README.md#isolated-postgresql-and-redis-tests-powershell)
to set both test URLs before running the database and Redis checks. The
acknowledgement test requires the disposable plaintext connection shown there.
Never substitute a production database. Missing environment variables cause
integration tests to skip.

```powershell
go test -count=1 ./...
go test -race ./...
go test -count=5 -run 'Concurrent|Concurrency|Rollback|LostCompletion|PoolClose|Shutdown|RedisReconnect|TransportFailure|CommittedUndispatched|RecoveryRace|RenewRace|RetryRaces|Heartbeat' ./...
go test ./internal/api -run '^$' -fuzz '^FuzzSubmission$' -parallel 3 -fuzztime 35s
go test ./internal/job -run '^$' -fuzz '^FuzzRetryDecision$' -parallel 3 -fuzztime 35s
```

Run the extended suite separately from the repository root. It needs PowerShell
7.4+, Go, Docker Compose v2 and a running Linux container engine. The script
builds for the Docker server architecture. It does not use the host test URLs.

```powershell
pwsh -NoProfile -File ./docs/reliability-demo.ps1
```

The script prints per-test logs and a JSON summary. A failed assertion, missing
seed result, tool failure or process deadline returns a nonzero exit code.
The runner has a 12-minute timeout. The host stops waiting after 13 minutes.
Run one suite per project invocation. Container and directory names include a
fresh GUID. A normal exit or handled failure removes the owned project and
temporary files and restores environment variables. If the host is killed or
Docker is unavailable, inspect the project name in the log before performing
any manual cleanup.

## Isolation and fault controls

The [system suite](../tests/system/) runs actual API, scheduler and worker
executables as independent Linux processes inside one test container. This
allows direct SIGKILL, SIGTERM and wait operations without granting the
container access to Docker. All eight processes have separate PostgreSQL
pools. The HTTP target listens on a dynamically allocated loopback port.
Only its exact IP and port are allowlisted. Each Compose project has a private
internal network. Fixed internal scrape ports never bind a host port.

The host accepts only predefined lifecycle commands for its own PostgreSQL,
Redis and Prometheus containers. A request file is renamed into place and
removed after the command finishes. PostgreSQL stores its disposable cluster
in the container writable layer so it survives restart. Each trial has a
fresh schema. Redis starts offline, restarts with no persistent data and is
stopped at the end of each trial. The runner collects safe log counts, metric
samples, process exits, receiver calls and SQL evidence. It never prints
ownership tokens or raw child stderr.

The two schedulers use seven-row promotion batches and three-row recovery
batches. Worker capacities are 4, 5, 2 and 3 by slot number. Leases last
three seconds, heartbeat interval is 600 ms, the operation timeout is 400 ms,
polling interval is 300 ms and shutdown budget is five seconds. Snapshot
interval is one second with a 400 ms query timeout. These are test settings.

## Assertions

[The invariant query](../tests/system/invariants.sql) runs as one PostgreSQL
statement, so jobs and attempts use one committed snapshot even during writes.
It accepts an expired running lease awaiting recovery. It checks ownership
fields, matching running attempts, exact attempt counts, unique contiguous
numbers, distinct credentials across attempts, terminal and attempt timestamps,
retry eligibility, replay parents, independent child configuration and budgets,
occurrence uniqueness and schedule cursor correspondence. Existing migrations
also enforce foreign keys, immutable identity fields, unique keys and bounds.

The scenario checks compare each expected job ID against the final status,
history length and receiver calls. They recheck original dead-letter history,
persisted retry eligibility, job identity across restarts, stale writes, and
the inability to claim terminal work. The stress test separately accounts
for committed claims, cancellation winners and eight seeded expired owners.
It checks the empty queue again after all goroutines finish.

The default stress fixture uses 80 submitted rows and eight occurrences.
The extended fixture uses five trials of 1,000 submitted rows plus eight
occurrences. Eight independent claim pools use limits 1 through 8 while two
other pools promote jobs, create occurrences and recover expired leases.
Priorities vary. The relative order of concurrent lock acquisition and
cancellation winners can change. SKIP LOCKED gives no strict global order.

## Process trials

Seeds 13, 137 and 1307 fix PCG workload shuffling and priorities. PostgreSQL
times, retry jitter, network timing, worker selection and process interleavings
remain live. Use the same seeds and barriers to reproduce the failure model.

1. Start two APIs, two schedulers and four workers without Redis. Check all
   eight Prometheus targets, polling fallback and publication failure.
   Start Redis and send 500 valid and 500 invalid messages to four subscribers.
   Check reception, coalescing, goroutine bounds and dispatcher scans.
2. Record HTTP deliveries before responding. Lock the job and observe the
   worker waiting in PostgreSQL during renewal or completion before killing it.
   Repeat on the final attempt after a retry. Check abandonment, replacement,
   stale-write rejection and exhaustion. The receiver compares raw calls
   with one credit per stable job ID. This is an in-memory demonstration.
3. Pause PostgreSQL with an active HTTP call. Require stale snapshot evidence,
   readiness failure, live probes, bounded API failure and a local lease
   cutoff. Stop the affected worker before resuming PostgreSQL. Observe
   recovery, restart PostgreSQL and require a fresh sample and successful API
   reads. Resolve the timed-out request from its key without retrying the write.
4. Send SIGTERM with both slots occupied, one renewal blocked, then release
   the lock and observe renewal during drain. Hold completion under another
   row lock, release it and join the worker. Restart all workers.
5. Stop Redis while a request is active. Verify readiness, retry, cancellation,
   concurrent equivalent and conflicting submission and replay requests,
   deferred replay rollback, a failed replay's child, lineage preservation and
   idempotency across both API restarts.
6. Stop both schedulers and Prometheus. Submit 500 shuffled jobs with eight
   HTTP clients across both APIs. The mix has 196 ordinary successes, four
   long executions, 100 delayed jobs, 50 retries followed by success,
   50 exhausted retries, 50 permanent failures and 50 future cancellations.
   A separate waiting retry is cancelled. Seed a schedule cursor two years
   behind to exercise three annual occurrences. Check the 100 persisted
   first delays against the 100–200 ms equal-jitter range.
7. Block both schedulers with a table lock. Kill one, cooperatively stop the
   other and stop an API during an active request and snapshot scan. Release
   the lock and verify request drain. Restart the processes, recover the
   backlogs and check final eligibility, metrics and job histories before
   restoring Prometheus and Redis. Check all targets and subscriptions again.
8. Compare quiescent process samples, stop every process and query server-side
   sessions and subscriptions. Pool totals include idle connections retained
   for reuse. Counters reset on process restart. A gap between commit and
   recording remains possible.

## Failure semantics and corrections

The real PostgreSQL acknowledgement test wraps a single test-only plaintext
connection. After the executor runs, the interceptor reads framed PostgreSQL
responses and closes the connection on CommandComplete for COMMIT before
delivering that frame to pgx. Subsequent cleanup reads preserve the evidence.
The worker reports an unconfirmed completion. An independent connection
checks the committed row and history. The executor is a counting stub in this
test. Deferred constraint failures exercise known rollback separately.

A paused database reproduced a worker shutdown overrun. A diagnostic process
stack showed pgxpool.Close waiting beyond eight seconds with a five-second
shutdown budget. The API and worker now register a deadline at process
cancellation and limit the final pool-close wait to its remaining time.
Dependencies still drain before Close starts. If cleanup expires, a warning
records incomplete cleanup and process exit releases remaining driver sockets.
The scheduler already has a process-level timeout. This change does not
interrupt arbitrary third-party code or declare a job successful.

The standard suite also exercises real loopback HTTP success, permanent and
retryable statuses, redirects, slow headers and bodies, connection refusal,
TCP reset, short bodies, large responses, invalid UTF-8, certificate rejection,
deadline expiry and cancellation. Resolver failure is injected without
contacting external DNS. No destination policy is relaxed.

## Recorded local run

The original run used Go 1.25.5. The complete PowerShell run reported 224.439 seconds before teardown.
Each seed produced 361 successful jobs, 104 dead letters and 51 cancellations.
The 516 rows include 511 submissions, three recurring occurrences and two
replay children. Each trial produced 571 persisted attempts, 571 HTTP
deliveries and 466 distinct downstream credits. No unexpected job outcome or
invariant violation was observed. The assignment of work to processes varied.

| Seed | Observation window | SQL checks during activity and transitions | Polling fallback | Redis restart to four subscriptions | Worker exit during DB pause |
| --- | ---: | ---: | ---: | ---: | ---: |
| 13 | 69.383 s | 24 | 205 ms | 4.408 s | 5.004 s |
| 137 | 78.476 s | 25 | 80 ms | 5.115 s | 5.047 s |
| 1307 | 56.487 s | 29 | 344 ms | 6.520 s | 5.008 s |

Fallback includes submission through observed successful completion.
Reconnection includes the Docker command. Process exit includes signal and
wait overhead. At quiescence the eight processes together used 118–119 Go
goroutines and 18–22 total pool connections with no acquisitions outstanding.
The baseline started without Redis and used 115–116 goroutines and 8–9 pool
connections. After stopping processes, zero application sessions and zero
worker subscriptions remained in every trial.

The five 1,008-job trials completed in 3.77 seconds and persisted 5,083
attempts including 40 abandoned attempts. All five drained with no remaining
running work. These fixtures are correctness checks on one machine.

## Interpretation and limits

The pre-dispatch crash boundary is simulated at the repository and worker
boundary by dropping a committed batch and expiring it before dispatch.
The process trials kill workers after receipt by the controlled target.
A real downstream side effect can repeat. To deduplicate, persist an idempotency
decision transactionally with the business effect. Replays receive a new job ID.
There is no exactly-once external execution guarantee.

An API response can be temporarily unavailable after database restart. A
previous snapshot alone cannot certify the current connection. Recheck
readiness and use the original idempotency key for uncertain writes.
The tests exercise local process and service failures, not multi-host network
partitions, clock skew, disk corruption, host power loss, or indefinite memory
growth. Grafana is outside this suite. No throughput or production availability
claims follow from these measurements.
