# ChronoMesh

ChronoMesh is a self-hosted Go service under development for scheduling and
tracking background jobs across independent worker processes. The goal is to
let applications delegate scheduling and retries while keeping business logic
in their own HTTP handlers.

## Status

CP-12 adds [Prometheus metrics, health probes and an optional Grafana dashboard](docs/observability.md).
The API, scheduler and worker serve `/metrics`, `/healthz` and `/readyz` on
separate loopback listeners at ports 9091, 9092 and 9093 respectively. Set
`WORKER_METRICS_ADDR=127.0.0.1:9094` for a second worker or set
`METRICS_ENABLED=false` to disable operational listeners and collection.
Each scheduler instance also needs its own `SCHEDULER_METRICS_ADDR` on a shared host.
Run `pwsh -NoProfile -File ./docs/observability-demo.ps1` for an isolated demo.

ChronoMesh supports non-destructive [dead-letter inspection and replay](#dead-letter-inspection-and-replay) alongside durable retries and
[optional Redis wakeups](#redis-availability-notifications). Three independent Go processes use
PostgreSQL 17 as the source of truth. The API accepts and manages jobs and
[recurring schedules](docs/api.md#recurring-schedules). The scheduler promotes
delayed jobs and retries, materializes due occurrences and recovers expired attempts. Workers [claim jobs](#atomic-job-claiming),
execute requests and persist outcomes. All three validate configuration, run
migrations and log JSON. Redis is optional.

**Use only with trusted submitters.** The API has no authentication or
authorization. Keep it isolated. Adding a worker enables outbound HTTP for
existing pending jobs as well as new submissions. A retry may repeat an external side effect.

## Local performance

Five warm 1,000-job bursts on a single 16-logical-CPU Docker host reached a
median **547.71 durable successes/s** from first submission through drain
(range 535.29–553.72). One eight-slot worker called a loopback receiver with
a 10 ms delay, using PostgreSQL 17 and Redis 7. At 100 submissions/s over
ten seconds, median P95 submission-to-commit latency was 20.83 ms.
See [workloads, measurements and reproduction instructions](docs/benchmarks.md)
for the different timing boundaries and limitations.

## Run locally

Use Go 1.25.5 or a compatible newer toolchain and PostgreSQL 17. The following
commands start the bundled local services, then the application. With an existing
PostgreSQL database, set `DATABASE_URL` and skip the Compose command.

In PowerShell terminal 1, from the repository root, start the API.

```powershell
docker compose up -d --wait
go run ./cmd/chronomesh
```

The three processes can start in any order. In terminal 2 run the scheduler.

```powershell
go run ./cmd/scheduler
```

In terminal 3 run the worker. The optional allowlist below enables only
the local test listener used in this example. Omit it for normal public
destinations. Set environment variables in the terminal running the process.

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
$submitted = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body $body
$uri = "$jobs/$($submitted.id)"
for ($i = 0; $i -lt 40; $i++) {
    $current = Invoke-RestMethod -Uri $uri
    if ($current.completed_at) { break }
    Start-Sleep -Milliseconds 500
}
$current.status
(Invoke-RestMethod -Uri "$uri/attempts").attempts
```

Expect `succeeded`, HTTP 200 and the excerpt `received`. Press Ctrl+C in
each terminal when finished. Liveness checks the API process. Readiness
pings PostgreSQL with a two-second deadline and returns HTTP 503 if it is
unavailable. Neither probe checks worker health or Redis.

## Configuration

Each process reads the process environment at startup. Unset variables use these
local defaults. Explicitly empty values fail validation.

```dotenv
APP_ENV=development
HTTP_ADDR=127.0.0.1:8080
LOG_LEVEL=info
DB_MAX_CONNS=10
DB_STARTUP_TIMEOUT=15s
DATABASE_URL=postgres://chronomesh:chronomesh_dev@127.0.0.1:5433/chronomesh?sslmode=disable
REDIS_URL=redis://127.0.0.1:6380/0
REDIS_NOTIFICATIONS_ENABLED=true
REDIS_NOTIFICATION_CHANNEL=chronomesh:v1:jobs:available
REDIS_OPERATION_TIMEOUT=500ms
# Optional WORKER_ID and WORKER_ALLOWLIST are unset by default.
WORKER_CONCURRENCY=4
POLL_INTERVAL=1s
SCHEDULER_POLL_INTERVAL=1s
SCHEDULER_BATCH_SIZE=100
RECOVERY_BATCH_SIZE=100
SCHEDULER_OPERATION_TIMEOUT=10s
LEASE_DURATION=30s
HEARTBEAT_INTERVAL=10s
HEARTBEAT_OPERATION_TIMEOUT=2s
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
| `SCHEDULER_BATCH_SIZE` | 100 | 1–1000 per phase for delayed jobs, due retries and recurring schedules |
| `RECOVERY_BATCH_SIZE` | 100 | 1–1000 expired attempts per scheduler pass |
| `SCHEDULER_OPERATION_TIMEOUT` | 10s | 10ms through 5m for each phase, including its whole batch |

The scheduler runs once on startup and waits between completed passes.
It uses its own poll interval. `POLL_INTERVAL` controls workers.
Idle passes log at debug level. Active passes report promotion, creation and
verified occurrence counts. Database startup or migration failure stops startup.
Once running, operation failures trigger automatic retries with increasing
delays up to 30 seconds or the configured poll interval if longer. Restarting
continues from PostgreSQL without any in-memory schedule recovery.

- **Immediate jobs** start pending with database-generated eligibility time.
  Workers may claim them immediately.
- **Delayed jobs** remain scheduled until PostgreSQL time reaches
  `scheduled_at`. A bounded update uses row locks with `SKIP LOCKED`, ordered
  by due time and UUID. It preserves the original time and leaves cancelled
  jobs, retries and other states untouched.
- **Retries** have a separate bounded promotion phase after delayed jobs.
  The two queues cannot consume each other's batch limit.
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

## Redis availability notifications

Redis 7 Pub/Sub shortens the wait for a worker's next PostgreSQL scan.
PostgreSQL alone decides eligibility, ownership and completion. Neither API
startup nor readiness requires Redis. Notifications default to enabled and
use the same settings in the API, scheduler and every worker.

| Setting | Default | Accepted values |
| --- | --- | --- |
| `REDIS_URL` | `redis://127.0.0.1:6380/0` | A Redis or TLS Redis URL (`redis` or `rediss`) with optional credentials, port and database number. URL query overrides are disabled. |
| `REDIS_NOTIFICATIONS_ENABLED` | `true` | `true` or `false` |
| `REDIS_NOTIFICATION_CHANNEL` | `chronomesh:v1:jobs:available` | 1–128 ASCII letters, digits, dots, underscores, colons or hyphens |
| `REDIS_OPERATION_TIMEOUT` | `500ms` | 10ms–5s for publication and subscription setup |
| `POLL_INTERVAL` | `1s` | 1ms–1h between fallback scans |

Use different channel names for different environments. [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/)
broadcasts across Redis database numbers. Protect access to the channel.
The only accepted message is the exact constant below.

```json
{"version":1,"type":"jobs_available"}
```

- **API** publishes after PostgreSQL commits a new pending submission or replay.
  Reusing a key for the same operation, cancelling or failing creates no hint.
- **Scheduler** publishes once per pass if promotion, recurring creation or
  recovery commits at least one pending job. Other independent failures in that
  pass leave these committed jobs eligible. Verifying an existing occurrence
  does not count as creating one.
- **Publishers** use a bounded synchronous call after commit. This adds up to
  the configured operation budget to the API response or scheduler pass.
  One retry for a transient Redis error shares that budget. Publication
  failures leave database state, HTTP responses and future scheduling intact.
- **Workers** start scanning without waiting for Redis. Each worker subscribes
  independently. The subscription acknowledgement triggers a catch-up scan
  on connection and reconnection. Failures use cancellable reconnect delays
  starting at 250ms and doubling up to 10s. Acknowledgement resets the delay.
  After 30s of silence the subscriber checks its Redis connection. Shutdown
  closes the subscription and stops reconnection while active HTTP work drains.

A hint can cover any number of jobs. Each worker retains at most one wakeup.
While full it waits for capacity. During PostgreSQL failure backoff, notifications
cannot accelerate queries. The first hint can wake an idle worker immediately.
After an empty hint scan, further hints are paced at 100ms without postponing
the next fallback poll. Duplicate broadcasts still compete through
`FOR UPDATE SKIP LOCKED`. Large worker fleets can produce a thundering herd
of empty scans. Targeted delivery is deferred.

Pub/Sub is ephemeral. Disconnected workers miss messages, and a process can
exit between the PostgreSQL commit and publication. There is no cross-system
transaction, durable outbox or execution acknowledgement. Polling continues
even with a healthy subscription. Without notifications, the normal extra
discovery wait can approach one `POLL_INTERVAL`, excluding scheduler delays,
occupied slots, database time and outages. Longer intervals reduce idle
queries but increase this fallback wait. Redis outages never trigger HTTP
retries, lease renewal or expired-job recovery.

### Local verification with PowerShell

For an isolated run, set these overrides in **each** process terminal before
the [local startup commands](#run-locally). Keep the same PostgreSQL settings
and the worker's exact test receiver allowlist.

```powershell
$env:REDIS_NOTIFICATIONS_ENABLED = 'true'
$env:REDIS_NOTIFICATION_CHANNEL = 'chronomesh:local:cp07'
$env:POLL_INTERVAL = '10s'
```

Wait for the worker's `Redis subscription ready` log and initial scan. Run
the [controlled submission](#controlled-local-execution) and inspect its
attempt. To observe broadcasts in another terminal with the bundled Redis,
run `docker compose exec redis redis-cli SUBSCRIBE chronomesh:local:cp07`.
Use Ctrl+C to stop the observer.

To use polling alone, set the following before restarting each process.
No Redis clients or subscriptions are created in this mode.

```powershell
$env:REDIS_NOTIFICATIONS_ENABLED = 'false'
```

For a synchronized latency comparison with the same fallback interval, run
`go test -v -count=1 -run '^TestPostgresRedisLatency$' ./internal/api`
inside the [isolated test session](#isolated-postgresql-and-redis-tests-powershell).

## Worker execution

Each `go run ./cmd/worker` process has one dispatcher and shares a PostgreSQL
pool and an HTTP client across its slots. Processes can start independently.
The dispatcher polls immediately, requests at most one job per free slot and
dispatches each committed claim directly. A slot stays occupied through result
persistence. No local backlog accumulates. A full worker pauses polling until
a slot opens. After empty or partial batches it waits for a notification
or the fallback interval. Claim
errors delay the next poll by 1, 2, 4, 8, 16 and then 30 seconds. A successful
poll resets that delay. A new poll never assumes a previous commit rolled back.

| Setting | Default | Worker behavior |
| --- | --- | --- |
| `WORKER_ID` | Generated | Hostname up to 64 bytes or a fallback prefix plus a cryptographically random process identifier. Overrides follow the claim rules below. |
| `WORKER_CONCURRENCY` | 4 | 1–100 slots per process. Size this for payload memory, database capacity and downstream load. |
| `WORKER_ALLOWLIST` | Unset | Up to 64 comma-separated trusted literal IP and port pairs. Omit to deny all private and loopback targets. |
| `POLL_INTERVAL` | 1s | 1ms–1h. Short intervals increase database load. |
| `JOB_TIMEOUT` | 5m | API default stored per job. The worker uses the persisted timeout. |
| `LEASE_DURATION` | 30s | Renewable ownership window, subject to the safety check below. |
| `HEARTBEAT_INTERVAL` | 10s | Whole milliseconds between renewal starts. |
| `HEARTBEAT_OPERATION_TIMEOUT` | 2s | 1ms–10s in whole milliseconds per renewal, including pool wait. |
| `SHUTDOWN_TIMEOUT` | 10s | Shared drain and cleanup window. |

### HTTP and network policy

**Only run ChronoMesh as a trusted internal service.** Any submitter can
cause outbound requests and read stored response excerpts. Require access
controls and independent network isolation. Avoid secrets in URLs, payloads
and responses. The worker never logs this content.

The worker validates the stored task, sends JSON for POST, PUT, PATCH, DELETE
and OPTIONS and omits bodies on GET and HEAD. See the
[wire contract and result fields](docs/api.md#execution-results). Each job
gets one HTTP/1.1 exchange. A shared transport disables connection reuse to
avoid implicit replay on stale pooled connections and to enforce fresh dial
checks. Proxies from the environment, redirect following and automatic
decompression are disabled. TLS certificate verification stays enabled.

At dial time, every DNS answer must pass policy. A single denied address
rejects the destination. The worker dials the first validated numeric address
directly, keeping the original HTTP Host and TLS name. It does not resolve
the name a second time. IPv4-mapped addresses are normalized. Loopback and
private addresses are denied by default. Link-local, unspecified, multicast,
carrier-grade NAT, documentation, benchmarking, transition, reserved and
known metadata destinations remain blocked, even with an allowlist entry.
Public IPv6 is restricted to ordinary global unicast within `2000::/3`.
Review the IANA [IPv4](https://www.iana.org/assignments/iana-ipv4-special-registry/)
and [IPv6](https://www.iana.org/assignments/iana-ipv6-special-registry/)
special-purpose registries when updating these exclusions.

Only literal private and loopback targets with an exact trusted port can
use the exception, for example `127.0.0.1:9099,[::1]:9099`. Hostnames cannot
use the exception through DNS. Trusting a pair permits every supported method
and path on that service. Configure each worker consistently. Network policy
is operator-only and is checked at execution, so a syntactically valid job
can still fail with `network_policy`.

### Deadlines, results and shutdown

A lease authorizes one attempt until its PostgreSQL expiry. Each active slot
renews independently, even during Redis outages and the HTTP shutdown drain.
[`RenewLease`](internal/postgres/renewal.go) uses the same job and attempt
locks and credentials as completion. After locking it samples `clock_timestamp()`
and checks strict, unexpired ownership. It keeps the later of the old expiry
and database time plus the lease. Only the job expiry and update time change.
No Redis publication, new attempt or expired ownership revival occurs.

Reserve 20% of the lease for completion, clamped to 100ms–2s. The heartbeat
interval plus its operation timeout plus this reserve must be **strictly less**
than the lease. A worker starts its local monotonic timer before each claim
or renewal. It adds the smaller of the configured duration and the difference
between the two returned database timestamps, then subtracts the reserve.
This charges the full round trip and avoids comparing clocks across hosts.
Only a timely acknowledged commit resets the ownership timer. The separate
absolute job timeout never moves. A five-minute task can span many 30-second
leases. This assumes normally advancing clocks. Clock jumps, suspension or
a paused process can invalidate local estimates. PostgreSQL checks ownership
again at completion.

Confirmed loss cancels HTTP and suppresses stale completion. An unavailable
database, timeout or uncertain commit grants no additional time. One retry
is allowed if its delay and full operation budget fit before the confirmed
cutoff. The delay is one quarter interval clamped to 50ms–1s. Otherwise
execution stops at that cutoff. The worker does not resend that attempt. Once HTTP finishes,
the worker cancels and joins any renewal before completing once within the
remaining confirmed lease and shutdown budgets. An unresolved job may stay
running until the scheduler recovers it. A token cannot fence effects at an external service.
Keep using the stable job ID to deduplicate downstream requests.

At full load each process has at most one in-flight renewal per slot. Defaults
mean four concurrent renewals at most and about 0.4 transactions per second
during sustained execution. Each uses two statements plus transaction control.
Pool waits consume the same budget. Size `DB_MAX_CONNS` for simultaneous
claims, renewals and completion, especially when a batch starts together.

#### Verify a long job in PowerShell

Use the controlled receiver from the local example with these lines as the
first two indented statements in `do_POST` to delay the response five seconds.

```python
        import time
        time.sleep(5)
```

Start the API and scheduler as above. Start the worker in a fresh terminal.

```powershell
$env:LEASE_DURATION = '2s'
$env:HEARTBEAT_INTERVAL = '500ms'
$env:HEARTBEAT_OPERATION_TIMEOUT = '300ms'
$env:WORKER_ALLOWLIST = '127.0.0.1:9099'
$env:LOG_LEVEL = 'debug'
go run ./cmd/worker
```

Submit from another terminal and check for one successful attempt and
multiple `lease renewed` messages in the worker log.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$body = @{name='long'; target_url='http://127.0.0.1:9099/receive'; timeout_ms=10000} | ConvertTo-Json
$j = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body $body
Start-Sleep -Seconds 8
(Invoke-RestMethod "$jobs/$($j.id)/attempts").attempts
```

#### Finalization

Insufficient time prevents sending the request. DNS and connection setup
and the TLS handshake each have a ten-second cap within the request budget.

After HTTP, [`Jobs.Complete`](internal/postgres/completion.go) locks the
matching running job and attempt, checking both IDs, worker, token and
attempt number. PostgreSQL samples its clock after locking and rejects
expired ownership. Duplicate or stale completion returns `ErrOwnershipLost`.
The job update and attempt completion use the same timestamp. Only terminal
jobs receive a completion time. The job
clears its owner, token and lease. The attempt retains historical credentials.
The count and original submission and occurrence identities stay unchanged.
An attempt update failure or unexpected row count rolls back the transaction.

Success records `succeeded` and clears the job error. Failure records a
`failed` attempt and applies the [retry policy](#automatic-retries).
A completion error is logged
without replaying the HTTP operation. A lost commit acknowledgement can mean
the result was stored. Otherwise the job may stay running past lease expiry
until a scheduler recovers it.

Ctrl+C or SIGTERM stops polling. Already active requests can drain. A claim
returned during shutdown that has not started is finalized as interrupted
when ownership permits. The final fifth of the shutdown window (at most two
seconds) is reserved for persistence after cancelling unfinished requests.
Completion is bounded by ten seconds, confirmed ownership and the cleanup
deadline. The process waits for slots to exit before closing resources.
Cancelling a request cannot undo an external effect. Downstream handlers
should deduplicate using the stable job ID. No exactly-once guarantee applies.

## Automatic retries

The worker makes one request per execution attempt. During completion,
PostgreSQL locks the current job and attempt. The [policy](internal/job/retry.go)
uses the locked attempt count and retry settings. Both the failed attempt
and the job's next state commit together. A stale owner cannot schedule a
retry. Unknown or malformed results are rejected before persistence.

| Outcome | Policy |
| --- | --- |
| Intact HTTP 200–299 | Succeed, even on the last attempt |
| HTTP 408, 425, 429, 500, 502, 503, 504 | Retry within budget |
| Other non-2xx responses, including redirects, 501, 505 and all other 5xx | Permanent failure |
| `dns_failure`, `connection_failure`, `response_read`, `timeout`, `interrupted` | Retry within budget |
| `insufficient_lease` | Retry if ownership still permits completion. Claim latency may be temporary. |
| `invalid_task` (including unsupported methods), `network_policy`, `tls_failure` | Permanent failure |
| Ownership loss or unconfirmed database write | No worker retry decision. PostgreSQL state governs subsequent recovery. |

A known non-2xx status takes precedence over a later read error, interruption
or timeout. A failed read of a 2xx response can trigger a retry. Workers
never follow redirects or apply `Retry-After`.

### Timing and attempt budget

`max_attempts` defaults to 3 and includes the first claim. Permanent failures
and failures at the limit go directly to `dead_letter`. For retryable
failure at attempt number **n** with capacity left, calculate in milliseconds.

```text
B = min(max_backoff_ms, initial_backoff_ms × 2^(n−1))
delay = uniform integer from max(1, ceil(B/2)) through B, inclusive
scheduled_at = PostgreSQL completion time + delay
```

The implementation checks the cap before doubling, including at attempt
100. Initial and maximum backoff default to 1,000 and 60,000 ms. With those
defaults the first two windows are 500–1,000 and 1,000–2,000 ms. A base of
1 ms always yields 1 ms. Equal jitter spreads simultaneous failures across
a window to reduce synchronized requests when a dependency recovers.

The job enters `retry_wait` with cleared ownership, a stable `last_error` and
null `completed_at`. The sampled time is stored once. It survives restarts
and replaces the previous eligibility timestamp, preserving submission
identity, idempotency key and recurring `occurrence_at`. Each scheduler
promotes due retries in eligibility and UUID order using PostgreSQL time and
`FOR UPDATE SKIP LOCKED`. A pass publishes at most one best-effort Redis hint
for all committed pending work. Entering `retry_wait` generates no hint.
Polling discovers promoted jobs even during Redis outages. Scheduler cadence,
backlog and available workers can postpone execution beyond the due time.

Cancellation can win while waiting or pending. A running claim returns HTTP
409 on cancellation. Only a new claim consumes another attempt and assigns a
new token. An expired running attempt is instead abandoned and recovered
immediately if capacity remains. Failed and abandoned attempts share one
budget. For example, a failed first attempt and abandoned second leave one
claim at the default limit.

**Repeated HTTP requests can repeat external effects.** A timeout can occur
after the receiver acts. Deduplicate by the stable `X-ChronoMesh-Job-ID`
across attempts, including after a crash.

### Verify retries in PowerShell

Run the API, scheduler, allowlisted worker and [controlled local receiver](#controlled-local-execution)
as above. Submit one job that succeeds on its third request and another that
always returns 503.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
foreach ($path in 'temporary', 'exhaust') {
    $body = @{
        name = $path
        target_url = "http://127.0.0.1:9099/$path"
        max_attempts = 3
        initial_backoff_ms = 1000
        max_backoff_ms = 1500
    } | ConvertTo-Json
    $job = Invoke-RestMethod $jobs -Method Post -ContentType application/json -Body $body
    $uri = "$jobs/$($job.id)"
    for ($i = 0; $i -lt 60; $i++) {
        $current = Invoke-RestMethod $uri
        if ($current.status -in 'succeeded','dead_letter') { break }
        Start-Sleep -Milliseconds 500
    }
    $current | Select-Object name,status,attempt_count,scheduled_at
    (Invoke-RestMethod "$uri/attempts").attempts | Format-Table attempt_number,status,http_status
}
```

Expect `503 → 503 → 200` and `succeeded` for the first job, then three
503 responses and `dead_letter` for the second.

## Dead-letter inspection and replay

The logical dead-letter queue consists of terminal `jobs` rows with status
`dead_letter`. A replay creates an independent pending job. The original
stays in the list with its failure, completion time and full attempt history.
Check that the underlying problem is resolved and determine whether the
receiver already acted before starting a replay.

| Endpoint | Purpose |
| --- | --- |
| `GET /api/v1/dead-letter/jobs?limit=20&offset=0` | Summaries ordered by completion time and UUID, newest first |
| `GET /api/v1/dead-letter/jobs/{id}` | Inspect the terminal job, retry configuration and last error |
| `GET /api/v1/jobs/{id}/attempts` | Inspect the source or child's paginated execution history |
| `POST /api/v1/dead-letter/jobs/{id}/replay` | Create a new job with a required replay-specific `Idempotency-Key` |

The child copies the task exactly and starts with zero attempts and a fresh
budget. It receives a new ID, no ownership or errors, and immediate eligibility
from PostgreSQL. It follows the ordinary claim, heartbeat, retry, cancellation
and crash recovery rules. The optional `replayed_from_job_id` in job details
and summaries points to the immediate source. A failed replay can itself be
replayed. A replay of a recurring occurrence runs once independently, without
the schedule ID or occurrence time. The original occurrence and schedule
cursor remain unchanged.

**Keep the replay key until the outcome is known.** The first request returns
201 and a Location for the child. Repeating the same key and source returns
200 with that child's current state, even after an API restart. Use the same
key after a lost response. Changing the source with that key returns 409.
Choosing a fresh key intentionally creates another execution.

Submission keys and replay keys have separate database namespaces. Neither
prevents duplicate external effects. Attempts on one job share its
`X-ChronoMesh-Job-ID`, but a replay sends a new ID and restarts
`X-ChronoMesh-Attempt` at 1. A receiver that must deduplicate across jobs
needs its own stable business identifier. Replay cannot undo earlier effects.

### Isolated PowerShell replay demonstration

Run from the repository root on Windows with PowerShell 7, Go and Docker.
The [demo](docs/recovery-demo.ps1) builds temporary binaries and starts its
own PostgreSQL, Redis and HTTP receiver on dynamic loopback ports.

```powershell
pwsh -NoProfile -File ./docs/recovery-demo.ps1 -Replay
```

It returns 503 to a one-attempt job, inspects the dead letter, requests a
replay, then returns 204 to the child. It checks that the same key returns
the successful child with HTTP 200 and cleans up its processes, containers
and binaries. See the [API walkthrough](docs/api.md#dead-letter-inspection-and-replay)
for individual requests. Keep this unauthenticated API isolated from untrusted callers.

## Automatic crash recovery

On startup and after every polling delay, each scheduler promotes delayed jobs
and due retries, materializes due schedules and runs one recovery batch. Each phase receives
a fresh `SCHEDULER_OPERATION_TIMEOUT` (default 10s). A phase failure still
allows the others to run before the existing scheduler backoff. Recovery
works with every worker offline. Restarting a scheduler resumes from the
committed PostgreSQL state.

[RecoverExpiredJobs](internal/postgres/recovery.go) selects up to
`RECOVERY_BATCH_SIZE` expired running jobs in lease expiry and UUID order.
The `jobs_expiring` index supports this scan. Independent schedulers lock the
job and matching current attempt with `FOR UPDATE SKIP LOCKED`. Like
renewal and completion, recovery checks the worker, token and attempt number.
After locking, it rechecks expiry against a fresh PostgreSQL
`clock_timestamp()`. An unexpired renewal or completed job stays intact.

One transaction marks each selected attempt `abandoned` with
`error_details=lease_expired`, preserving its worker, start, ID, number and
private token. The job loses its current ownership, records the same reason
in `last_error` and keeps its original ID, eligibility time, submission
identity, recurring occurrence and attempt count.

| Budget at expiry | Job after commit |
| --- | --- |
| `attempt_count < max_attempts` | Immediately claimable as `pending`. The next claim increments the count and creates a new attempt and token. |
| `attempt_count >= max_attempts` | Terminal `dead_letter` with the abandonment timestamp, including when the limit is one. |

Both updates must affect the entire locked batch. A mismatch rolls it back.
Missing, conflicting or mismatched attempts are excluded so valid rows can
progress. When no valid batch is available the scheduler checks for corrupt
ownership and reports `inconsistent` with normal failure backoff. Operators
must investigate these rows. Recovery never fabricates history. An uncertain
commit produces no recovery hint. Later passes inspect durable state again,
and workers can poll for pending work even if Redis is down.

After the last heartbeat (normally every 10s), a lease usually has up to
`LEASE_DURATION` (30s) left. The scheduler waits `SCHEDULER_POLL_INTERVAL`
(1s) **between** passes. Phase durations, skipped locks, outages, backoff,
batch backlog and worker availability add latency. These settings give no
fixed recovery deadline. Larger batches can drain a backlog faster while
holding more locks per transaction.

**HTTP delivery is at least once within the attempt budget.** Abandonment
means the outcome is unknown. A crash can happen before sending, in flight,
after a side effect or after a response but before completion commits.
The next attempt may repeat the request. A stale worker cannot renew or
complete a replacement attempt. Its remote handler may still run. Use
`X-ChronoMesh-Job-ID` as a downstream idempotency key and record it atomically
with the effect where possible. Confirmed failures follow the [retry policy](#automatic-retries).

### Demonstrate a crash in PowerShell

From the repository root on Windows with Go, PowerShell 7 and Docker running,
launch the [isolated demo](docs/recovery-demo.ps1) in a new shell process.

```powershell
pwsh -NoProfile -File ./docs/recovery-demo.ps1
```

It builds temporary binaries and starts fresh PostgreSQL and Redis containers
on dynamic loopback ports. The local receiver observes the first request,
then the script kills only worker A before responding. Worker B waits for
scheduler recovery and receives the same job ID. Expect two requests and
ordered history showing `abandoned` then `succeeded`. The script removes its
own containers and binaries on exit.

## Atomic job claiming

Only trusted internal worker code can call
[`Jobs.Claim(ctx, workerID, limit, leaseDuration)`](internal/postgres/claiming.go).
An empty poll returns an empty slice and no error.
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
including those with expired leases. Only scheduler recovery can return them to pending.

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

Worker IDs identify processes for diagnostics. Completion verifies both
job ID and claim token and checks lease validity. UUIDs are private
ownership credentials with no monotonic fencing order.

A connection loss during commit can leave the outcome unknown. The caller
receives an error and no claims. The repository never automatically retries.
A committed but unacknowledged claim can remain running until scheduler recovery. Exclusive current database ownership and unique persisted attempts
do not guarantee exactly-once HTTP effects. A stale worker could still send
a request. At-least-once execution requires idempotent handlers.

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
- `replay_requests` maps a unique replay key to one unique child UUID. The
  child's immutable source supplies the parent identity.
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

Migration 0004 adds the nullable parent reference with restricted deletion,
a self-reference check and an immutability trigger. A partial parent index
supports foreign-key lookups. The partial dead-letter index supplies completion
order directly. Existing rows have no parent. As with previous migrations,
allow for write blocking during index creation on a large table.

[Replay](internal/postgres/replay.go) holds a shared row lock on the source,
reserves the key and child ID by unique insert, then copies the task inside
PostgreSQL. A deferred foreign key requires the child at commit. A conflicting
insert waits for the winner and reads the committed child in a fresh
READ COMMITTED statement. Failed transactions leave neither record. Only a
newly committed child triggers a best-effort Redis hint. If the hint is lost
or Redis is offline, workers discover the pending child through polling.

### Intended lifecycle

Submission uses PostgreSQL time to choose pending or scheduled. The scheduler
promotes due scheduled jobs to pending. Cancellation is available for pending,
scheduled and retry_wait. Internal claiming changes pending to running.
Completion changes running to succeeded, retry_wait or dead_letter.

| From | Possible next states |
| --- | --- |
| scheduled | pending, cancelled |
| pending | running, cancelled |
| running | succeeded, pending (expired lease), retry_wait, dead_letter |
| retry_wait | pending, cancelled |

Succeeded, dead_letter and cancelled are terminal. No unrestricted status
update is exposed.

## Planned V1 architecture

- The current stack uses Go's net/http, log/slog, pgx/v5, robfig/cron/v3,
  go-redis/v9 and the Prometheus Go client.

## Reliability verification

The [CP-13 reliability suite](docs/reliability.md) exercised two APIs, two
schedulers and four worker processes against disposable PostgreSQL and Redis.
All three local seeds matched the expected 516 job outcomes and 571 persisted
attempts per seed. Five independent claiming trials also passed with 1,008
jobs each. These checks include worker crashes, database restart, Redis loss
and a dropped commit acknowledgement. External effects can repeat.

Run `pwsh -NoProfile -File ./docs/reliability-demo.ps1` from the repository
root with Docker Desktop running Linux containers. The extended suite uses
a private Compose project without publishing host ports.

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

[MIT license](LICENSE)
