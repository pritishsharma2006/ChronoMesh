# ChronoMesh

ChronoMesh is a self-hosted Go service under development for scheduling and
tracking background jobs across independent worker processes. The goal is to
let applications delegate scheduling and retries while keeping business logic
in their own HTTP handlers.

## Status

CP-01 implements environment validation, structured JSON logs, a process
liveness endpoint and graceful HTTP shutdown. Compose defines local PostgreSQL
17 and Redis 7 services. The Go executable does not connect to either service.
Job submission, scheduling, execution and recovery are still planned.

## Run locally

Use Go 1.25.5 or a compatible newer toolchain. Docker with Compose is optional
for this checkpoint. From the repository root, run

```sh
go run ./cmd/chronomesh
```

In another terminal, run `curl -i http://127.0.0.1:8080/healthz` (use
`curl.exe` in Windows PowerShell). Expect HTTP 200 and `{"status":"ok"}`.
This checks process liveness only. Press Ctrl+C to drain HTTP requests and exit.

## Configuration

The binary reads the process environment at startup. Unset variables use these
local defaults. Explicitly empty values fail validation.

```dotenv
APP_ENV=development
HTTP_ADDR=127.0.0.1:8080
LOG_LEVEL=info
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
lease expiry. Connection URLs and worker settings are validated only.

## Local infrastructure

Copy `.env.example` to `.env` for optional Compose overrides. Compose reads
this file automatically. The Go process only sees exported variables. Keep
the connection URLs in sync with any changes to the development credentials,
database name or host ports. Use these sample credentials only for local development.

```sh
docker compose config --quiet
docker compose up -d --wait
docker compose ps
docker compose down
```

| Service | Host address | Container port | Compose override |
| --- | --- | --- | --- |
| PostgreSQL | `127.0.0.1:5433` | `5432` | `POSTGRES_PORT` |
| Redis | `127.0.0.1:6380` | `6379` | `REDIS_PORT` |

For example, setting `POSTGRES_PORT=15433` in `.env` changes the host port.
Export `DATABASE_URL` with port `15433` for the Go process as well. Container
health checks always use the internal ports.

Both services retain data in named volumes
after shutdown. PostgreSQL initialization settings apply on first startup
with an empty volume.

## Planned V1 architecture

- A REST API will accept immediate, delayed and recurring HTTP jobs with
  submission idempotency. A scheduler will calculate run times in UTC.
- PostgreSQL will own job state, attempts and leases. Independent worker pools
  will claim jobs transactionally with row locks. Redis will provide optional
  wake-ups. Polling PostgreSQL will cover missed notifications.
- Workers will renew leases via heartbeats. A recovery service will reclaim
  abandoned jobs. Claim tokens will prevent stale workers from updating state.
- Execution will target at-least-once delivery within retry limits. HTTP
  handlers must tolerate duplicates even with idempotent submission. Plans
  include bounded execution, backoff with jitter, dead letters and replay.
- The current stack uses Go's net/http and log/slog. Planned integrations
  include pgx/v5, go-redis/v9, robfig/cron/v3 and Prometheus.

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

[MIT license](LICENSE)
