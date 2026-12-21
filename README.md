# ChronoMesh

ChronoMesh is a self-hosted Go service under development for scheduling and
tracking background jobs across independent worker processes. The goal is to
let applications delegate scheduling and retries while keeping business logic
in their own HTTP handlers.

## Status

CP-03 exposes a [versioned job management API](docs/api.md) for submission,
lookup, filtering, cancellation and attempt history. PostgreSQL 17 owns durable
state and submission idempotency. Startup validates configuration and runs
embedded migrations. The process logs JSON and drains HTTP requests before
closing the connection pool. Redis is unused.

**Jobs are stored only.** Future jobs remain scheduled until a later checkpoint
implements promotion. Workers, execution, recurring schedules, retries and
recovery are planned. This API has no authentication or authorization. Keep
the default loopback binding and provide access controls before sharing it.

## Run locally

Use Go 1.25.5 or a compatible newer toolchain and PostgreSQL 17. The following
commands start the bundled local services, then the application. With an existing
PostgreSQL database, set `DATABASE_URL` and skip the Compose command.

```sh
docker compose up -d --wait
go run ./cmd/chronomesh
```

In another PowerShell terminal, check the two probes.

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
responses and errors. Press Ctrl+C to shut down.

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
LEASE_DURATION=30s
HEARTBEAT_INTERVAL=10s
JOB_TIMEOUT=5m
SHUTDOWN_TIMEOUT=10s
```

Set overrides before starting the process, for example `export LOG_LEVEL=debug`
in Bash or `$env:LOG_LEVEL = "debug"` in PowerShell. Log levels are debug,
info, warn and error. Use a positive integer for concurrency and positive Go
durations for intervals and timeouts. Heartbeats must be more frequent than
lease expiry. `JOB_TIMEOUT` supplies the API default and must be a whole
number of milliseconds from 1 ms through 24 hours.

`DB_MAX_CONNS` limits each process to 1–1000 pooled connections.
`DB_STARTUP_TIMEOUT` bounds startup ping and migrations together. The initial
ping and connection attempts each have a five-second cap. Startup fails before
listening if PostgreSQL or migrations fail.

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

Submission uses PostgreSQL time to choose pending or scheduled. Cancellation
is implemented for pending, scheduled and retry_wait. The remaining transitions
in this table are planned.

| From | Possible next states |
| --- | --- |
| scheduled | pending, cancelled |
| pending | running, cancelled |
| running | succeeded, retry_wait, dead_letter |
| retry_wait | pending, cancelled |

Succeeded, dead_letter and cancelled are terminal. No unrestricted status
update is exposed.

## Planned V1 architecture

- A scheduler will promote due jobs and calculate recurring run times in UTC.
- Independent worker pools
  will claim jobs transactionally with row locks. Redis will provide optional
  wake-ups. Polling PostgreSQL will cover missed notifications.
- Workers will renew leases via heartbeats. A recovery service will reclaim
  abandoned jobs. Claim tokens will prevent stale workers from updating state.
- Execution will target at-least-once delivery within retry limits. HTTP
  handlers must tolerate duplicates even with idempotent submission. Plans
  include bounded execution, backoff with jitter, dead letters and replay.
- The current stack uses Go's net/http, log/slog and pgx/v5. Planned integrations
  include go-redis/v9, robfig/cron/v3 and Prometheus.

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
    go test -count=1 -v -run '^TestPostgres' ./internal/postgres ./internal/api
    if ($LASTEXITCODE -ne 0) { throw 'Integration tests failed' }
    go test -count=10 -run '^TestPostgres(Concurrency|Idempotency)$' ./internal/api
    if ($LASTEXITCODE -ne 0) { throw 'Concurrency tests failed' }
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
