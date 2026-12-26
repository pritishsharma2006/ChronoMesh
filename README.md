# ChronoMesh

**Schedule anywhere. Execute everywhere.**

[![CI](https://github.com/pritishsharma2006/ChronoMesh/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/pritishsharma2006/ChronoMesh/actions/workflows/ci.yml)
[![License MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

ChronoMesh is a self-hosted Go scheduler for HTTP jobs. Submit immediate,
delayed or recurring work through a REST API. Workers claim jobs atomically,
renew leases and record each attempt in PostgreSQL. Schedulers promote retries
and recover expired work. Your HTTP handlers retain the business logic.

[API](docs/api.md) · [Execution](docs/execution.md) · [Operations](docs/observability.md) ·
[Security](SECURITY.md) · [Contributing](CONTRIBUTING.md) · [Release notes](CHANGELOG.md)

**For trusted networks only.** The API has no built-in authentication or
authorization. Submitters can trigger outbound requests and read responses.

## Engineering results

The throughput runs used one Docker host and five warm trials of 1,000
jobs each. These controlled results do not predict production capacity.

| Experiment | Observed result | Evidence |
| --- | --- | --- |
| API only, workers stopped | Median 5,297.74 accepted jobs/s | [Timing](docs/benchmarks.md#throughput) · [Trials](docs/measurements/trials.csv) |
| Submission through durable completion, eight slots and a 10 ms HTTP receiver | Median 547.71 successful jobs/s | [Timing](docs/benchmarks.md#throughput) · [Trials](docs/measurements/trials.csv) |
| Two APIs, two schedulers and four workers | Three local fault trials with 516 jobs and 571 attempts each, no observed invariant violations | [Scenarios](docs/reliability.md#process-trials) · [Recorded run](docs/reliability.md#recorded-local-run) |

## Run locally

Use PowerShell 7.4+ on Windows, Git, Go 1.26.12 and Docker Desktop with
Linux containers and Compose v2 or newer. For manual setup also install
Python 3 as `python`.

```powershell
git clone https://github.com/pritishsharma2006/ChronoMesh.git
Set-Location ChronoMesh
go mod download
```

### Quick start

```powershell
pwsh -NoProfile -File ./docs/benchmark.ps1 -Scenario demo -Trials 1
```

This example builds all three services and runs them with disposable
PostgreSQL, Redis and an HTTP receiver. Expect three `succeeded` jobs.
The immediate and delayed jobs take one attempt each. The retry job gets
503 once and succeeds on attempt two. The script removes its Compose
project and leaves results under `tmp/benchmarks`. Use the [manual setup](#manual-setup) to send your own requests.

## Architecture

```mermaid
flowchart LR
    Client[Application] -->|REST| API[API]
    API -->|Submit and inspect| DB[(PostgreSQL)]
    Scheduler[Scheduler] -->|Promote, materialize and recover| DB
    Worker[Worker pool] -->|Claim, renew and complete| DB
    Worker -->|HTTP request| Handler[Application handler]
    API -.->|Wake up| Redis[(Redis Pub/Sub)]
    Scheduler -.->|Wake up| Redis
    Redis -.->|Optional hint| Worker
```

PostgreSQL owns the queue, schedules, attempts and replay mappings. The
API persists immediate and delayed jobs. Schedulers poll for due work,
materialize five-field UTC cron occurrences and recover expired leases.
Workers claim eligible rows with transactional locks and `SKIP LOCKED`.
Each claim creates a numbered attempt and a fresh ownership token in
the same transaction. Multiple instances can share the database.

Redis 7 can reduce [idle dispatch latency](docs/benchmarks.md#redis-notification-comparison). Lost or duplicated hints cannot
grant ownership. Workers continue polling during a Redis outage. Without
PostgreSQL, startup fails or running components lose access to durable
state. Workers stop relying on a lease they cannot confirm. After the
database returns, schedulers can recover expired work.

## Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> scheduled : future submission
    [*] --> pending : immediate submission, occurrence or replay
    scheduled --> pending : due
    pending --> running : claim
    running --> succeeded : successful completion
    running --> retry_wait : retryable failure with budget
    retry_wait --> pending : retry due
    running --> pending : expired lease with budget
    running --> dead_letter : permanent failure or exhausted budget
    scheduled --> cancelled
    pending --> cancelled
    retry_wait --> cancelled
    succeeded --> [*]
    cancelled --> [*]
    dead_letter --> [*]
```

The attempt budget includes the initial execution. Retryable failures
use capped exponential backoff with equal jitter. Expiry marks the old
attempt abandoned and either requeues immediately or ends the job.
Replay creates a new job and preserves the dead letter. Cancellation
does not interrupt running jobs.

**HTTP effects can occur zero, one or multiple times.** Repeated crashes
after a claim but before sending HTTP can exhaust the attempt budget
without reaching the destination. A worker can lose its connection after the
handler succeeds but before completion is confirmed. Use an
`Idempotency-Key` on submission and a durable downstream deduplication
key for effects. `X-ChronoMesh-Job-ID` stays stable across attempts,
while `X-ChronoMesh-Attempt` changes. Use a business identifier for
deduplication across separate jobs or replays.

A claim protects a database row. It cannot ensure exactly-once execution.
A stale worker cannot renew or complete an attempt after losing the
matching unexpired lease. Its HTTP request may already have taken effect.
Recovery never refunds an abandoned attempt. With no budget left the job
becomes a dead letter.

PostgreSQL can commit completion while the acknowledgement is lost.
The worker records an unconfirmed outcome and does not immediately
repeat HTTP. Check the durable ledger. If the transaction did not commit,
recovery may deliver again. Store the stable job ID with the business
effect in one downstream transaction to deduplicate those requests.

## Repository map

| Location | Responsibility |
| --- | --- |
| [cmd](cmd/) | API, scheduler and worker entry points |
| [internal/api](internal/api/) and [job](internal/job/) | HTTP contracts, validation and retry decisions |
| [internal/postgres](internal/postgres/) | pgx pools, embedded migrations and atomic state transitions |
| [internal/scheduler](internal/scheduler/) and [worker](internal/worker/) | robfig/cron scheduling, lease heartbeats and Go HTTP execution |
| [internal/notify](internal/notify/) | Optional go-redis publications and subscriptions |
| [internal/config](internal/config/) and [observability](internal/observability/) | Environment validation, Prometheus collectors and probes |
| [deploy/observability](deploy/observability/) | Optional Prometheus and Grafana setup |
| [tests/system](tests/system/) | Database invariants, multi-process fault tests and benchmarks |

## Manual setup

Use a fresh development database. Compose starts PostgreSQL 17 and Redis 7.
Open each PowerShell terminal in the repository root and run the Go
programs on the host.

```powershell
go build ./...
docker compose config --quiet
```

The defaults work without a configuration file. See [configuration](#configuration)
for port overrides. Each process runs the [embedded migrations](docs/execution.md#persistence-and-migrations)
automatically before becoming ready. Use a database role allowed to create
schema objects. There is no separate migration command.

In PowerShell terminal 1, from the repository root, start the API.

```powershell
docker compose up -d --wait
go run ./cmd/chronomesh
```

The three processes can start in any order. In terminal 2 run the scheduler.

```powershell
go run ./cmd/scheduler
```

In terminal 3 run the worker. The allowlist adds an exception for the local
test listener. Public destinations remain available. Set environment variables in the terminal running the process.

```powershell
$env:WORKER_ALLOWLIST = '127.0.0.1:9099'
go run ./cmd/worker
```

### Controlled local execution

Use an isolated development database with no unrelated pending jobs. Start
a dedicated test receiver in terminal 4 with Python 3. It returns 200 by
default and simulates failures on the two retry demonstration paths.

```powershell
@'
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        attempt = int(self.headers.get("X-ChronoMesh-Attempt", "1"))
        failed = self.path == "/exhaust" or (self.path == "/temporary" and attempt < 3)
        self.send_response(503 if failed else 200)
        self.end_headers()
        self.wfile.write(b"received")
    def log_message(self, *args):
        pass
ThreadingHTTPServer(("127.0.0.1", 9099), Receiver).serve_forever()
'@ | python -
```

In terminal 5 check the API, submit a job and inspect the attempt.

```powershell
curl.exe -i http://127.0.0.1:8080/healthz
curl.exe -i http://127.0.0.1:8080/readyz
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$body = @{
    name = 'demo'
    target_url = 'http://127.0.0.1:9099/receive'
    payload = @{ event = 'demo' }
} | ConvertTo-Json -Depth 4
$headers = @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }
$submitted = Invoke-RestMethod -Method Post -Uri $jobs -Headers $headers -ContentType 'application/json' -Body $body
$submitted | Select-Object id, status
$uri = "$jobs/$($submitted.id)"
for ($i = 0; $i -lt 40; $i++) {
    $current = Invoke-RestMethod -Uri $uri
    if ($current.completed_at) { break }
    Start-Sleep -Milliseconds 500
}
$current | Select-Object status, attempt_count | ConvertTo-Json
(Invoke-RestMethod -Uri "$uri/attempts").attempts | Select-Object http_status, response_excerpt | ConvertTo-Json
```

The first POST returns HTTP 201 with a generated UUID and initial status
`pending`. Reuse the same headers and body to retry the submission.
Running the entire example again creates a fresh key. The final two GET
requests should produce these selected fields.

```json
{"status":"succeeded","attempt_count":1}
```

```json
{"http_status":200,"response_excerpt":"received"}
```

### Troubleshooting and shutdown

| Symptom | Check |
| --- | --- |
| Port already allocated | Change the [host port and corresponding URL](#local-infrastructure) together. For application listener conflicts change `HTTP_ADDR` or the role's metrics address and update clients. |
| Startup ping or migration failed | Check `docker compose ps`, `docker compose logs postgres`, the database URL, schema privileges and existing volume credentials. |
| Healthy API but no progress | `/healthz` checks liveness. `/readyz` checks PostgreSQL within two seconds. Neither checks worker progress. Inspect attempts, due times, scheduler and worker logs, and confirm all roles use the same database. |
| Attempt reports `network_policy` | Use the exact trusted literal IP and port in the URL and worker exception. A hostname cannot use the exception. Restart the worker after changing settings. |

Stop submissions, press Ctrl+C in the API and scheduler terminals, then
stop workers. Let requests drain before stopping the receiver. Run
`docker compose down` without `--volumes` to retain named volumes.

### Network boundaries

Keep API and operational listeners on loopback or behind authenticated,
authorized and encrypted ingress. Use deployment secrets instead of the
sample credentials. Restrict PostgreSQL, Redis, Prometheus and Grafana
access. Workers check DNS answers, dial a checked address and refuse
redirects. Use network egress rules as well. Review [security guidance](SECURITY.md)
before widening access.

## Configuration

Each process reads its environment at startup. Unset variables use local defaults.

[.env.example](.env.example) lists the environment variables and development
credentials. Set overrides in every relevant process terminal. The Go programs
do not load dotenv files.

| Settings | Defaults and constraints |
| --- | --- |
| API | `HTTP_ADDR=127.0.0.1:8080`, `JOB_TIMEOUT=5m`, maximum 24h |
| Database | `DATABASE_URL` targets local PostgreSQL. `DB_MAX_CONNS=10` per process, `DB_STARTUP_TIMEOUT=15s` |
| Notifications | `REDIS_URL` targets local Redis. Set `REDIS_NOTIFICATIONS_ENABLED=false` to poll only |
| Scheduler | `SCHEDULER_POLL_INTERVAL=1s`, `SCHEDULER_BATCH_SIZE=100`, `RECOVERY_BATCH_SIZE=100` |
| Worker | `WORKER_CONCURRENCY=4` (1–100), `POLL_INTERVAL=1s`. Optional `WORKER_ID` and exact IP and port exceptions in `WORKER_ALLOWLIST` |
| Ownership | `LEASE_DURATION=30s`, `HEARTBEAT_INTERVAL=10s`, `HEARTBEAT_OPERATION_TIMEOUT=2s`. Leave room for renewal and completion before expiry |
| Process | `APP_ENV=development`, `LOG_LEVEL=info`, `SHUTDOWN_TIMEOUT=10s` |
| Monitoring | `METRICS_ENABLED=true`. Separate loopback listeners on 9091 (API), 9092 (scheduler) and 9093 (worker) |

Assign unique listener addresses to additional processes on the same host.
See the [operations guide](docs/observability.md) for metrics, probes, snapshot
settings and shutdown, and the [execution guide](docs/execution.md) for timing
constraints, destination policy and retry examples.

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

## Reliability verification

The [distributed reliability suite](docs/reliability.md) exercised two APIs, two
schedulers and four worker processes against disposable PostgreSQL and Redis.
All three local seeds matched the expected 516 job outcomes and 571 persisted
attempts per seed. Five independent claiming trials also passed with 1,008
jobs each. These checks include worker crashes, database restart, Redis loss
and a dropped commit acknowledgement. External effects can repeat.

Run `pwsh -NoProfile -File ./docs/reliability-demo.ps1` from the repository
root with a Docker engine running Linux containers. The extended suite uses
a private Compose project without publishing host ports.

## Development checks

```sh
gofmt -l .
go mod verify
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
go test -cover ./...
go build ./...
```

Formatting should print no paths. Race detection requires cgo and a compatible
C compiler. GitHub Actions runs formatting, vet, tests, race checks and builds
on Linux for pushes and pull requests.

### Isolated PostgreSQL and Redis tests (PowerShell)

CI provides PostgreSQL 17 and Redis 7. Without `TEST_DATABASE_URL` the
PostgreSQL tests skip. Without `TEST_REDIS_URL` the Redis tests skip.
Combined tests need both. Each Redis test uses a random channel and a local
TCP relay to interrupt only its own connections. The suite never flushes Redis.
Run this from the repository root in a fresh PowerShell session. Docker assigns
free loopback ports and the two temporary containers use memory-backed storage.

```powershell
$id = docker run -d --rm --tmpfs /var/lib/postgresql/data -e POSTGRES_USER=chronomesh -e POSTGRES_PASSWORD=localtest -e POSTGRES_DB=chronomesh_test -p 127.0.0.1::5432 postgres:17
if ($LASTEXITCODE -ne 0) { throw 'Test database startup failed' }
$redisId = $null
try {
    $redisId = docker run -d --rm --tmpfs /data -p 127.0.0.1::6379 redis:7
    if ($LASTEXITCODE -ne 0) { throw 'Test Redis startup failed' }
    $redisPort = (docker port $redisId 6379/tcp).Split(':')[-1]
    $env:TEST_REDIS_URL = "redis://127.0.0.1:$redisPort/0"
    $port = (docker port $id 5432/tcp).Split(':')[-1]
    for ($i = 0; $i -lt 30; $i++) {
        docker exec $id pg_isready -h 127.0.0.1 -U chronomesh -d chronomesh_test
        if ($LASTEXITCODE -eq 0) { break }
        Start-Sleep -Seconds 1
    }
    if ($LASTEXITCODE -ne 0) { throw 'PostgreSQL unavailable' }
    $env:TEST_DATABASE_URL = "postgres://chronomesh:localtest@127.0.0.1:$port/chronomesh_test?sslmode=disable"
    docker exec $redisId redis-cli ping
    if ($LASTEXITCODE -ne 0) { throw 'Test Redis unavailable' }
    go test -count=1 -v -run '^TestRedis' ./internal/notify
    if ($LASTEXITCODE -ne 0) { throw 'Redis tests failed' }
    go test -count=1 -v -run '^TestPostgres' ./internal/postgres ./internal/api ./cmd/scheduler ./cmd/worker
    if ($LASTEXITCODE -ne 0) { throw 'Integration tests failed' }
    go test -count=10 -run '^TestPostgres(Concurrency|Idempotency)$' ./internal/api
    if ($LASTEXITCODE -ne 0) { throw 'Concurrency tests failed' }
    go test -count=10 -run '^TestPostgresScheduling(Concurrency|Locks)$' ./internal/postgres
    if ($LASTEXITCODE -ne 0) { throw 'Scheduler concurrency tests failed' }
    go test -count=10 -run '^TestPostgresClaim(Concurrency|Cancellation)$' ./internal/postgres
    if ($LASTEXITCODE -ne 0) { throw 'Claim concurrency tests failed' }
    go test -count=10 -run '^(TestPostgresWorkerEndToEnd|TestPostgresComplete.*|TestPool.*)$' ./internal/api ./internal/postgres ./internal/worker
    if ($LASTEXITCODE -ne 0) { throw 'Worker tests failed' }
    go test -count=10 -run '^(TestRedis.*|TestWorkerWakeups|TestWorkerFallback|TestPostgresRedisWorkers)$' ./internal/notify ./internal/worker ./internal/api
    if ($LASTEXITCODE -ne 0) { throw 'Notification tests failed' }
    go test -count=1 ./...
    if ($LASTEXITCODE -ne 0) { throw 'Full suite failed' }
    go test -race -count=1 ./...
    if ($LASTEXITCODE -ne 0) { throw 'Race suite failed' }
} finally {
    Remove-Item Env:TEST_DATABASE_URL -ErrorAction SilentlyContinue
    Remove-Item Env:TEST_REDIS_URL -ErrorAction SilentlyContinue
    if ($redisId) { docker stop $redisId }
    docker stop $id
}
```

The suite requires the database name `chronomesh_test` and accepts only
`sslmode` as a URL option. Each run creates and removes its own random schema.
Never use a development or production database for this suite.

## Limitations

- No built-in authentication, tenant isolation or managed TLS termination.
- Polling, backlog and external response times affect latency. Priority is
  applied to eligible unlocked jobs. Concurrent completion order can differ.
- Keep PostgreSQL backed up and monitor growth. There is no automatic job
  retention policy or bundled database failover.
- One submitted JSON payload is limited to 1 MiB, with a separate limit on
  normalized JSONB text. A job permits at most 100 attempts.

## License

ChronoMesh is distributed under the [MIT License](LICENSE).
