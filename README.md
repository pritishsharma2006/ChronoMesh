# ChronoMesh

ChronoMesh is a self-hosted Go service under development for scheduling and
tracking background jobs across independent worker processes. The goal is to
let applications delegate scheduling and retries while keeping business logic
in their own HTTP handlers.

## Status

CP-05 adds [atomic job claiming](#atomic-job-claiming) for independent workers.
The standalone scheduler supports [recurring schedules](docs/api.md#recurring-schedules).
The API accepts immediate and delayed jobs and provides lookup, filtering,
cancellation and attempt history. The scheduler promotes due jobs and creates
pending jobs from UTC cron schedules. PostgreSQL 17 owns all durable state.
Both executables validate configuration, apply migrations and log JSON.
Neither requires a running Redis instance.

**Pending jobs are not executed yet.** Workers, outbound requests, retries
and recovery are planned. The API has no authentication or authorization.
Keep the default loopback binding and provide access controls before sharing it.

## Run locally

Use Go 1.25.5 or a compatible newer toolchain and PostgreSQL 17. The following
commands start the bundled local services, then the application. With an existing
PostgreSQL database, set `DATABASE_URL` and skip the Compose command.

```sh
docker compose up -d --wait
go run ./cmd/chronomesh
```

Start the scheduler in a separate PowerShell terminal from the same directory
with the same database settings. Multiple instances can run concurrently.
The API and scheduler can start in either order.

```powershell
go run ./cmd/scheduler
```

In another PowerShell terminal, check the two API probes.

```powershell
curl.exe -i http://127.0.0.1:8080/healthz
curl.exe -i http://127.0.0.1:8080/readyz
```

Both return HTTP 200 with `{"status":"ok"}` when healthy. Liveness only checks
the process. Readiness pings PostgreSQL with a two-second deadline and returns
HTTP 503 with `{"status":"unavailable"}` on failure. Neither checks Redis.
Try a local submission from PowerShell.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$body = @{ name = 'demo'; target_url = 'https://example.org/task' } | ConvertTo-Json
$job = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body $body
Invoke-RestMethod -Uri "$jobs/$($job.id)"
```

See the [API reference](docs/api.md) for idempotency, pagination, cancellation,
responses and errors. Press Ctrl+C in each process terminal to shut down.
The API drains HTTP requests. The scheduler cancels pending database work and
closes the pool within the configured shutdown window.

## Configuration

The binary reads the process environment at startup. Unset variables use these
local defaults. Explicitly empty values fail validation.

```dotenv
APP_ENV=development
HTTP_ADDR=127.0.0.1:8080
LOG_LEVEL=info
DB_MAX_CONNS=10
DB_STARTUP_TIMEOUT=15s
DATABASE_URL=postgres://chronomesh:chronomesh_dev@127.0.0.1:5433/chronomesh?sslmode=disable
REDIS_URL=redis://127.0.0.1:6380/0
WORKER_CONCURRENCY=4
POLL_INTERVAL=1s
SCHEDULER_POLL_INTERVAL=1s
SCHEDULER_BATCH_SIZE=100
SCHEDULER_OPERATION_TIMEOUT=10s
LEASE_DURATION=30s
HEARTBEAT_INTERVAL=10s
JOB_TIMEOUT=5m
SHUTDOWN_TIMEOUT=10s
```

Set overrides before starting the process, for example `export LOG_LEVEL=debug`
in Bash or `$env:LOG_LEVEL = "debug"` in PowerShell. Log levels are debug,
info, warn and error. Use a positive integer for concurrency and positive Go
durations for intervals and timeouts. Heartbeats must be more frequent than
lease expiry. `LEASE_DURATION` (default 30s) and the API default
`JOB_TIMEOUT` must each be a whole number of milliseconds from 1 ms through
24 hours.

`DB_MAX_CONNS` limits each process to 1–1000 pooled connections.
`DB_STARTUP_TIMEOUT` bounds startup ping and migrations together. The initial
ping and connection attempts each have a five-second cap. Startup fails before
listening if PostgreSQL or migrations fail.

## Scheduling

| Setting | Default | Accepted values |
| --- | --- | --- |
| `SCHEDULER_POLL_INTERVAL` | 1s | 10ms through 1h between passes |
| `SCHEDULER_BATCH_SIZE` | 100 | 1–1000 delayed jobs and independently up to that many schedules per pass |
| `SCHEDULER_OPERATION_TIMEOUT` | 10s | 10ms through 5m for each phase, including its whole batch |

The scheduler runs once on startup and waits between completed passes.
It uses its own poll interval. `POLL_INTERVAL` remains reserved for workers.
Idle passes log at debug level. Active passes report promotion, creation and
verified occurrence counts. Database startup or migration failure stops startup.
Once running, operation failures trigger automatic retries with increasing
delays up to 30 seconds or the configured poll interval if longer. Restarting
continues from PostgreSQL without any in-memory schedule recovery.

- **Immediate jobs** start pending with database-generated eligibility time.
  The scheduler leaves them alone.
- **Delayed jobs** remain scheduled until PostgreSQL time reaches
  `scheduled_at`. A bounded update uses row locks with `SKIP LOCKED`, ordered
  by due time and UUID. It preserves the original time and leaves cancelled
  jobs, retries and other states untouched.
- **Recurring jobs** follow [five-field UTC cron](docs/api.md#recurring-schedules).
  Each pass selects enabled, due schedules by next run time and UUID. Each
  occurrence has its own transaction. The scheduler locks the schedule again,
  checks the original due time and enabled flag, copies the task to a pending
  job and advances the schedule. The job and advancement commit together.

**Catch-up policy.** Each scheduler processes at most one occurrence of a
given schedule per pass. The next time is calculated from the persisted
occurrence time, including after an outage. Additional missed occurrences
remain due for later passes. Long outages can create a backlog. Skipping and
coalescing missed runs are deferred.

Concurrent processes skip busy rows. A unique schedule ID and occurrence time
pair prevents duplicate persisted occurrences. An existing occurrence must
match the original task before advancement, regardless of its current state.
A permanently invalid stored task, uncomputable cron expression or mismatched
occurrence disables that schedule and preserves its due time for inspection.
The pass logs the count and first affected ID. A failed database write rolls
back that occurrence. Already committed occurrences remain intact.

Disabling a schedule is permanent in V1. The same row lock serializes disabling
and job creation. No new job can materialize after disable commits. Previous
jobs remain independent. Uniqueness here covers persisted occurrences only.
External handlers must eventually tolerate duplicate execution.

## Atomic job claiming

Only trusted internal worker code can call
[`Jobs.Claim(ctx, workerID, limit, leaseDuration)`](internal/postgres/claiming.go).
Neither executable calls it yet. An empty poll returns an empty slice and no error.
Worker IDs are 1–128 UTF-8 bytes without control characters or surrounding
whitespace. Invalid requests return `ErrInvalid` before database access.
Use `Config.LeaseDuration` and request only as many jobs as there are free
execution slots. A batch of 100 is the hard maximum and can carry up to
100 MiB of JSON alone. The operation has a ten-second deadline, shortened
by any earlier caller deadline.

Two independent readers could otherwise choose the same pending job before
either updates it. PostgreSQL locks each candidate until the transaction ends.
`SKIP LOCKED` lets another worker move past busy rows. Immediate jobs, promoted
delayed jobs and materialized occurrences all use the same queue.

```sql
SELECT id FROM jobs
WHERE status = 'pending' AND scheduled_at <= statement_timestamp()
  AND attempt_count < max_attempts
  AND worker_id IS NULL AND claim_token IS NULL AND lease_expires_at IS NULL
ORDER BY priority DESC, scheduled_at, created_at, id
LIMIT $1 FOR UPDATE SKIP LOCKED
```

Higher priorities win, then earlier eligibility, earlier creation and finally
UUID. This order applies only to visible, unlocked, eligible jobs. Concurrent
workers have no global FIFO or priority guarantee. Sustained high-priority
traffic can starve lower priorities. All running jobs remain ineligible,
including those with expired leases.

### Ownership and failure handling

1. After locking the IDs, a second statement samples `clock_timestamp()` once.
   A set-based update changes pending jobs to running, increments each attempt
   count once, sets the worker ID and generates a fresh `gen_random_uuid()` per
   job. The sample supplies `updated_at` and the lease starts at that instant.
   PostgreSQL adds the requested whole milliseconds to calculate expiration.
2. The update's `RETURNING` rows feed an insert of running attempts with the
   same job, count, worker, token and start time. The unique job and attempt
   number pair prevents duplicates. Completion and result fields remain empty.
   The statement joins the matching records and restores queue order.
3. A missing match, insert conflict or other statement failure aborts the whole
   batch. Only a successful commit releases the results to the caller. Each
   result carries the task and retry settings, job and attempt IDs, attempt
   number, worker, private token and persisted timestamps including expiration.

If cancellation holds the row lock, claiming skips the row. A committed
cancellation makes it ineligible. If claiming wins, cancellation rechecks
the status after waiting and returns HTTP 409. The scheduler promotes only
scheduled jobs. Revisiting a recurring occurrence preserves its ownership.

Worker IDs identify processes for diagnostics. Future writes must match both
job ID and claim token and check current lease validity. UUIDs are private
ownership credentials with no monotonic fencing order. Commit and delivery
can consume lease time. **CP-06 must check the lease before starting work
and never start with an expired lease.** Renewal and recovery are deferred.

A connection loss during commit can leave the outcome unknown. The caller
receives an error and no claims. The repository never automatically retries.
A committed but unacknowledged claim can remain running until lease recovery
exists. Exclusive current database ownership and unique persisted attempts
do not guarantee exactly-once HTTP effects. A stale worker could still send
a request. Future at-least-once execution requires idempotent handlers.

## Local infrastructure

Copy `.env.example` to `.env` for optional Compose overrides. Compose reads
this file automatically. The Go process only sees exported variables. Keep
the connection URLs in sync with any changes to the development credentials,
database name or host ports. Use these sample credentials only for local development.

```sh
docker compose config --quiet
docker compose up -d --wait
docker compose ps
```

| Service | Host address | Container port | Compose override |
| --- | --- | --- | --- |
| PostgreSQL | `127.0.0.1:5433` | `5432` | `POSTGRES_PORT` |
| Redis | `127.0.0.1:6380` | `6379` | `REDIS_PORT` |

For example, setting `POSTGRES_PORT=15433` in `.env` changes the host port.
Export `DATABASE_URL` with port `15433` for the Go process as well. Container
health checks always use the internal ports.

Run `docker compose down` after stopping the application. Named volumes retain data. PostgreSQL initialization settings apply on first startup
with an empty volume.

## Persistence and migrations

The database must exist and the application role must be able to create schema
objects. Startup runs embedded `internal/postgres/migrations/NNNN_name.sql` files
in ascending version order. A dedicated PostgreSQL session holds an advisory
lock across the run. Closing that session releases the lock. Each file and its
`schema_migrations` record commit together. A failure rolls back that version
and stops startup. Completed versions are skipped. Add new numbered files for
changes and leave applied files unchanged. There is no automatic database reset.

- `jobs` stores HTTP task details, JSONB payload, eligibility, retry limits,
  ownership and completion. Running jobs require a worker, UUID claim token
  and lease expiry. Other states forbid them. Only terminal jobs have a
  completion timestamp. Non-null submission keys are unique (256 bytes max).
- `job_attempts` stores history by job and positive attempt number. Attempt
  states are running, succeeded, failed and abandoned. Completed attempts
  require a finish time. HTTP codes range from 100 to 599. Error text is
  limited to 4096 bytes and response excerpts to 8192 bytes.
- `recurring_schedules` stores cron text, task configuration and run times.
  The immutable pair of schedule ID and occurrence time prevents duplicate
  occurrences even when a job's eligibility changes.

PostgreSQL supplies UUIDs and timestamps by default. Times use TIMESTAMPTZ
and UTC. Timeout and backoff durations use integer milliseconds from 1 through
86,400,000. Maximum backoff must cover initial backoff.

Migration 0002 stores an immutable JSONB snapshot for keyed API submissions.
Unique keys serialize competing inserts. Equivalent replays return the current
job. A changed submission or an older key without an identity returns HTTP 409.
The API lists job summaries newest first with UUID as the tie-breaker and an
optional status filter. Concurrent inserts can shift offset pages.

Migration 0003 replaces the non-unique `jobs_pending` partial index in one
transaction. It retains the pending predicate and priority and eligibility
prefix, inserting `created_at` before UUID for the full claim order. No
repository query requires the old UUID tie order. Keeping both would add
write costs on every queue entry and exit. The API and scheduler use separate
indexes. Building the replacement can block writes on a large existing table,
so allow for this during startup. All constraints stay in place.

### V1 safety limits

- Jobs and recurring schedules allow **1–100 total attempts**, including the
  initial execution. A value of 1 allows no retries. Attempt numbers are
  unique per job and range from 1 to 100.
- The repository checks the **1 MiB (1,048,576 bytes)** submitted JSON limit
  before validating JSON syntax or sending data to PostgreSQL. Every byte
  counts, including whitespace.
- PostgreSQL independently limits `octet_length(payload::text)` to 1 MiB on
  both tables. This measures the normalized text produced from JSONB. The
  original formatting is lost, and physical storage can use compression.
  Normalization can discard whitespace or add spaces after separators, so a
  submission at the raw limit can still exceed the database limit. Either
  size violation returns `ErrInvalid` through the repository.

Job lists and attempt history require a limit of 1–100 and a zero-based
offset of 0–1,000,000. Invalid parameters return `ErrInvalid`.
`Attempts(ctx, jobID, limit, offset)` returns an `AttemptPage` in ascending
attempt-number order. Start at offset 0 and advance by `len(page.Attempts)`
while `page.HasMore` is true. An existing job with no attempts or an offset
past its history returns an empty page with `HasMore=false`. A missing job
returns `ErrNotFound`.

### Intended lifecycle

Submission uses PostgreSQL time to choose pending or scheduled. The scheduler
promotes due scheduled jobs to pending. Cancellation is available for pending,
scheduled and retry_wait. Internal claiming changes pending to running.
Other transitions in this table are planned.

| From | Possible next states |
| --- | --- |
| scheduled | pending, cancelled |
| pending | running, cancelled |
| running | succeeded, retry_wait, dead_letter |
| retry_wait | pending, cancelled |

Succeeded, dead_letter and cancelled are terminal. No unrestricted status
update is exposed.

## Planned V1 architecture

- Future workers will use the claiming repository. Redis will provide optional
  wake-ups. Polling PostgreSQL will cover missed notifications.
- Workers will renew leases via heartbeats. A recovery service will reclaim
  abandoned jobs. Claim tokens will prevent stale workers from updating state.
- Execution will target at-least-once delivery within retry limits. HTTP
  handlers must tolerate duplicates even with idempotent submission. Plans
  include bounded execution, backoff with jitter, dead letters and replay.
- The current stack uses Go's net/http, log/slog, pgx/v5 and robfig/cron/v3.
  Planned integrations include go-redis/v9 and Prometheus.

## Development checks

```sh
gofmt -l .
go mod tidy
go vet ./...
go test ./...
go test -race ./...
go test -cover ./...
go build ./...
```

Formatting should print no paths. Race detection requires cgo and a compatible
C compiler. GitHub Actions runs formatting, vet, tests, race checks and builds
on Linux for pushes and pull requests.

### Isolated PostgreSQL tests (PowerShell)

Without `TEST_DATABASE_URL`, `go test ./...` runs the unit tests and skips
the PostgreSQL suite. CI sets the variable for an isolated PostgreSQL 17
service. Locally, run the following from the repository root in a fresh
PowerShell session. Docker assigns a free loopback port. Only the temporary
container created here is stopped. Its database uses memory-backed storage.

```powershell
$id = docker run -d --rm --tmpfs /var/lib/postgresql/data -e POSTGRES_USER=chronomesh -e POSTGRES_PASSWORD=localtest -e POSTGRES_DB=chronomesh_test -p 127.0.0.1::5432 postgres:17
if ($LASTEXITCODE -ne 0) { throw 'Test database startup failed' }
try {
    $port = (docker port $id 5432/tcp).Split(':')[-1]
    for ($i = 0; $i -lt 30; $i++) {
        docker exec $id pg_isready -h 127.0.0.1 -U chronomesh -d chronomesh_test
        if ($LASTEXITCODE -eq 0) { break }
        Start-Sleep -Seconds 1
    }
    if ($LASTEXITCODE -ne 0) { throw 'PostgreSQL unavailable' }
    $env:TEST_DATABASE_URL = "postgres://chronomesh:localtest@127.0.0.1:$port/chronomesh_test?sslmode=disable"
    go test -count=1 -v -run '^TestPostgres' ./internal/postgres ./internal/api ./cmd/scheduler
    if ($LASTEXITCODE -ne 0) { throw 'Integration tests failed' }
    go test -count=10 -run '^TestPostgres(Concurrency|Idempotency)$' ./internal/api
    if ($LASTEXITCODE -ne 0) { throw 'Concurrency tests failed' }
    go test -count=10 -run '^TestPostgresScheduling(Concurrency|Locks)$' ./internal/postgres
    if ($LASTEXITCODE -ne 0) { throw 'Scheduler concurrency tests failed' }
    go test -count=10 -run '^TestPostgresClaim(Concurrency|Cancellation)$' ./internal/postgres
    if ($LASTEXITCODE -ne 0) { throw 'Claim concurrency tests failed' }
    go test -count=1 ./...
} finally {
    Remove-Item Env:TEST_DATABASE_URL -ErrorAction SilentlyContinue
    docker stop $id
}
```

The suite requires the database name `chronomesh_test` and accepts only
`sslmode` as a URL option. Each run creates and removes its own random schema.
Never use a development or production database for this suite.

[MIT license](LICENSE)
