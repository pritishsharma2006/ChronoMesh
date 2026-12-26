# ChronoMesh job and schedule API

The public server keeps its JSON `/healthz` and PostgreSQL-backed `/readyz`
probes. Prometheus scrapes a separate listener at `127.0.0.1:9091/metrics`
by default. The [operations guide](observability.md) covers configuration,
worker and scheduler probes, and snapshot freshness. Request metrics use route
templates and status classes. Retrying an equivalent submission or replay
increments the idempotent outcome only. Use the job and attempt APIs for
authoritative state after a timeout or restart.

The API manages jobs and recurring schedules. A separate scheduler
promotes delayed jobs, creates pending jobs for due occurrences and recovers expired leases.
The [worker process](execution.md#worker-execution) claims and executes
pending tasks. Claiming and completion are internal. A committed claim
appears as a running job and running attempt. Cancellation then returns
HTTP 409. Claim tokens and submission identities stay private.
See [local setup](../README.md#run-locally) for separate API, scheduler
and worker terminals and a controlled execution example.

**Trusted deployments only.** The default listener is `127.0.0.1:8080`. There
is no authentication, authorization or tenant isolation. Anyone with access
can read job details and payloads, replay dead letters, cancel jobs and manage schedules.
Do not expose this service publicly without authentication, authorization
and network isolation. Any submitter can trigger HTTP requests and read
excerpts. Avoid secrets in URLs, payloads and responses. Submission checks
syntax only. Workers apply [destination policy](execution.md#http-and-network-policy)
at dial time. Only operators can set `WORKER_ALLOWLIST`.

## Routes

| Method and path | Successful result |
| --- | --- |
| `POST /api/v1/jobs` | 201 and a job with a Location header, or 200 and the current job on replay |
| `GET /api/v1/jobs` | 200 and a page of summaries |
| `GET /api/v1/jobs/{id}` | 200 and a job |
| `POST /api/v1/jobs/{id}/cancel` | 200 and the cancelled job |
| `GET /api/v1/jobs/{id}/attempts` | 200 and a page of attempts |
| `GET /api/v1/dead-letter/jobs` | 200 and a page of dead-letter summaries |
| `GET /api/v1/dead-letter/jobs/{id}` | 200 and the complete dead-letter job |
| `POST /api/v1/dead-letter/jobs/{id}/replay` | 201 and Location on creation, 200 on equivalent repeat |
| `POST /api/v1/schedules` | 201 with the schedule and Location header |
| `GET /api/v1/schedules` | 200 with a page of schedule summaries |
| `GET /api/v1/schedules/{id}` | 200 with the stored schedule |
| `POST /api/v1/schedules/{id}/disable` | 200 with the disabled schedule |
| `GET /healthz` | 200 while the HTTP process is live |
| `GET /readyz` | 200 if PostgreSQL responds within two seconds, otherwise 503 |

Use a hyphenated UUID for `{id}`. Go also accepts HEAD on GET routes.
Responses use `application/json`. Job requests return an `X-Request-ID` header
for matching structured logs. Database calls inherit the request context with
a five-second deadline from handler entry. Neither probe requires Redis.

## PowerShell walkthrough

For this cancellation walkthrough, leave workers stopped until you have
cancelled the example job. Reuse the same key and body for a submission retry.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$headers = @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }
$body = @{
    name = 'send-order-confirmation'
    target_url = 'https://example.org/tasks/send-email'
    payload = @{ order_id = 'ORD-1001' }
    priority = 5
    timeout_ms = 30000
} | ConvertTo-Json -Depth 5
$submit = @{
    Uri = $jobs
    Method = 'Post'
    Headers = $headers
    ContentType = 'application/json'
    Body = $body
}
$job = Invoke-RestMethod @submit
Invoke-RestMethod @submit
$uri = "$jobs/$($job.id)"
Invoke-RestMethod -Uri $uri
Invoke-RestMethod -Uri "$($jobs)?status=pending&limit=20&offset=0"
Invoke-RestMethod -Uri "$uri/attempts?limit=20&offset=0"
Invoke-RestMethod -Method Post -Uri "$uri/cancel"
Invoke-RestMethod @submit
```

The final replay returns the same cancelled job. A fresh key starts a separate
submission.

## Submit

Use `Content-Type: application/json`. Media type parameters such as
`charset=utf-8` are accepted. Send exactly one UTF-8 JSON object up to
2 MiB (2,097,152 bytes). Field names are case-sensitive. Duplicate top-level
fields, unknown fields, server-owned fields and explicit nulls except for
`payload` are invalid. Defaults apply only to omitted fields.

| Field | Default | Validation |
| --- | --- | --- |
| `name` | Required | Nonblank string, at most 256 UTF-8 bytes |
| `target_url` | Required | HTTP or HTTPS, up to 4096 UTF-8 bytes, ASCII hostname or IP literal, optional port 1–65535, no credentials, controls or fragments |
| `method` | POST | GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS, at most 16 bytes |
| `payload` | `{}` | Any JSON value including null, subject to both size checks below |
| `priority` | 0 | Signed 32-bit integer |
| `scheduled_at` | PostgreSQL current time | RFC3339 string with Z or numeric offset, converted to UTC and truncated to microseconds |
| `max_attempts` | 3 | Integer 1–100 including the initial execution |
| `initial_backoff_ms` | 1000 | Integer 1–86,400,000, at most the maximum backoff |
| `max_backoff_ms` | 60000 | Integer 1–86,400,000 |
| `timeout_ms` | `JOB_TIMEOUT` in milliseconds (300000 locally) | Integer 1–86,400,000 |

The raw JSON value of `payload` and its PostgreSQL JSONB text rendering must
each fit 1 MiB (1,048,576 bytes). Spacing can change during normalization.
A request can meet the body limit and still fail either payload check.

PostgreSQL compares the requested timestamp with its clock during insertion.
Future jobs start as `scheduled`. Omitted, past and due times start as `pending`.
The scheduler promotes due jobs on its next available pass. Without a scheduler,
they remain scheduled until an instance starts. The original eligibility time
survives promotion. A subsequent retry replaces `scheduled_at` with its
next eligibility time. Idempotency checks still use the original request.

Example request

```json
{
  "name": "send-order-confirmation",
  "target_url": "https://example.org/tasks/send-email",
  "payload": {"order_id": "ORD-1001"},
  "priority": 5,
  "timeout_ms": 30000
}
```

Example response with HTTP 201 and
`Location: /api/v1/jobs/07176c67-ea26-4443-8fbd-cc050df0658c`

```json
{
  "id": "07176c67-ea26-4443-8fbd-cc050df0658c",
  "name": "send-order-confirmation",
  "status": "pending",
  "priority": 5,
  "attempt_count": 0,
  "max_attempts": 3,
  "scheduled_at": "2026-12-21T07:53:38.123456Z",
  "created_at": "2026-12-21T07:53:38.123456Z",
  "updated_at": "2026-12-21T07:53:38.123456Z",
  "completed_at": null,
  "target_url": "https://example.org/tasks/send-email",
  "method": "POST",
  "payload": {"order_id": "ORD-1001"},
  "initial_backoff_ms": 1000,
  "max_backoff_ms": 60000,
  "timeout_ms": 30000,
  "last_error": null
}
```

### Submission idempotency

Without a key each accepted POST creates a job. Supply one nonblank
`Idempotency-Key` value of at most 256 UTF-8 bytes, without commas or controls.
The namespace is global to the database. A unique constraint arbitrates
concurrent inserts across processes. A losing insert compares the effective
submission with an immutable JSONB snapshot in a fresh database statement.

All ten fields above participate after defaults. Omitted time has a stable
null identity, separate from the generated eligibility time. Explicit times
compare at UTC microsecond precision. Strings compare literally. JSONB ignores
object key order and insignificant whitespace, keeps the last value for duplicate
nested object keys and preserves array order. Numeric equality uses PostgreSQL
numeric precision within its supported range. For example, `1`, `1.0` and
`1e0` compare equal, while adjacent integers above 2^53 remain distinct.

Equivalent requests return HTTP 200 with current state even after cancellation.
A different request or a legacy key without a stored identity returns HTTP 409.
The original row is preserved. Retrying with the same key is useful if a
connection drops before the client receives the response. This guarantee
covers submission only.

## Dead-letter inspection and replay

Use `GET /api/v1/dead-letter/jobs` for a page of lightweight summaries.
The response contains `jobs`, `limit`, `offset` and `has_more`. Ordering is
`completed_at DESC, id DESC`. Limit defaults to 20 and accepts 1–100.
Offset defaults to zero and accepts 0–1,000,000. Status filters, duplicate
parameters and other query fields return 400. The ordinary jobs list keeps
its creation-time ordering.

Inspect the selected job and its attempts before replay. Check whether the
original receiver already processed the request. Only a dead-letter job is
eligible. An invalid UUID returns 400. Inspection returns 404 for missing or
non-dead-letter jobs. The replay POST returns 404 for missing jobs and 409
for existing jobs in another state.

### PowerShell workflow

Use an isolated instance and choose the source ID explicitly. The
[disposable demo](execution.md#isolated-powershell-replay-demonstration)
also exercises these operations.

```powershell
$api = 'http://127.0.0.1:8080/api/v1'
$dead = "$api/dead-letter/jobs"
(Invoke-RestMethod "$($dead)?limit=20&offset=0").jobs
$source = Read-Host 'Dead-letter job ID to inspect'
Invoke-RestMethod "$dead/$source"
(Invoke-RestMethod "$api/jobs/$source/attempts?limit=20&offset=0").attempts
```

After resolving the cause and deciding to execute again, generate and save
one key for this operation. Reuse it on every repeat.

```powershell
$key = [guid]::NewGuid().ToString()
$headers = @{ 'Idempotency-Key' = $key }
$uri = "$dead/$source/replay"
$child = Invoke-RestMethod -Uri $uri -Method Post -Headers $headers
$child | Select-Object id,status,attempt_count,replayed_from_job_id
$again = Invoke-RestMethod -Uri $uri -Method Post -Headers $headers -ContentType application/json -Body '{}'
$again.id -eq $child.id
(Invoke-RestMethod "$api/jobs/$($child.id)/attempts").attempts
```

Send one nonblank `Idempotency-Key` of at most 256 UTF-8 bytes without commas
or control characters. Missing or malformed keys return 400. Send either zero
body bytes (no content type required) or an empty JSON object with
`Content-Type: application/json`. The replay limit is 1 KiB. Fields, task
overrides, null, malformed JSON, multiple values and query parameters are
rejected. Inspection accepts no query parameters on an individual ID.

The first request returns HTTP 201 and `Location: /api/v1/jobs/{child-id}`.
Example fields from the standard job response follow.

```json
{
  "id": "00000000-0000-4000-8000-000000000002",
  "replayed_from_job_id": "00000000-0000-4000-8000-000000000001",
  "status": "pending",
  "attempt_count": 0,
  "completed_at": null,
  "last_error": null
}
```

The child copies name, method, target, payload, priority, timeout and retry
policy. No submission key, attempts, errors, lease or ownership transfer.
The source stays terminal with its history intact. A recurring occurrence
produces an independent one-off job without `schedule_id` or `occurrence_at`.
The schedule and source occurrence are unchanged. A child's immutable
`replayed_from_job_id` appears in details and summaries, including after
cancellation. Ordinary jobs omit it. Each generation references its direct
parent. Inspect earlier generations using their ordinary job URLs.

### Three idempotency boundaries

- **Submission** associates a submission key with the original request snapshot.
- **Replay** uses an independent key namespace. Same source and key return the
  existing child in its current state with HTTP 200, even after restart. If
  commit acknowledgement is uncertain, repeat with the same key. Reuse for
  another dead letter returns 409 `idempotency_conflict`. A different key
  deliberately creates a separate job.
- **External execution** can repeat side effects. A replay has a new
  `X-ChronoMesh-Job-ID` and fresh attempt numbers, so deduplication on the
  original ID alone will not suppress a replay. Use a business-level key
  across jobs if the operation requires it.

## Availability notifications

After a new pending submission or replay commits, the API makes a synchronous,
best-effort [Redis publication](execution.md#redis-availability-notifications)
when enabled. This can add up to `REDIS_OPERATION_TIMEOUT` (default 500ms)
to the response. A failed publish still returns the committed job with
HTTP 201. Repeated requests returning existing jobs and scheduled submissions do not publish.
Polling discovers new replays even if Redis is down.
The scheduler signals after it makes delayed or recurring work available.

The signal contains only a version and event type. Multiple workers can wake
from it. A missing or duplicated message never assigns ownership. Workers
also poll PostgreSQL, normally every second. Neither health endpoint checks
Redis. Submission, cancellation and attempt history contracts are unchanged.
Notification settings belong to process configuration and cannot be set
by API callers.

## Execution results

Workers send the persisted JSONB payload as JSON with
`Content-Type: application/json` on POST, PUT, PATCH, DELETE and OPTIONS. GET and HEAD omit
the body. Formatting may differ from the submitted bytes. Requests use
`User-Agent: ChronoMesh/1`, `X-ChronoMesh-Job-ID` and `X-ChronoMesh-Attempt`.
The job ID is stable across attempts. Handlers can use it as a deduplication
key. No ownership secrets, custom headers or stored credentials are sent.

| Outcome | Job | Attempt |
| --- | --- | --- |
| HTTP 200–299 with a successful bounded read | succeeded | succeeded |
| Retryable failure with attempts remaining | retry_wait | failed |
| Permanent failure or exhausted retry budget | dead_letter | failed |

The [classification matrix and PowerShell examples](execution.md#automatic-retries)
cover automatic retries. HTTP 408, 425, 429, 500, 502, 503 and 504 qualify.
Other non-2xx statuses are permanent, including redirects. Workers never
follow redirects. DNS, connection, read, timeout, interruption and insufficient
lease budget failures qualify while ownership remains valid. A known non-2xx
status takes precedence. Invalid tasks, policy violations and TLS failures
are permanent.

For failed attempt n the capped delay is the smaller of `max_backoff_ms` and
`initial_backoff_ms × 2^(n−1)`. Equal jitter selects an integer millisecond
from half that value rounded up through the full value, inclusive. PostgreSQL
stores the resulting `scheduled_at` once. Inspect `GET /api/v1/jobs?status=retry_wait`
or the individual job for eligibility. The scheduler promotes due jobs to
pending even without Redis. Waiting jobs have null `completed_at` and can
be cancelled with `POST /api/v1/jobs/{id}/cancel`. Promotion preserves the
count. Only claiming creates another attempt. Abandoned and failed attempts
consume the same budget. Repeated requests can repeat side effects.

The persisted timeout (default five minutes) remains absolute per attempt.
[Worker heartbeats](execution.md#deadlines-results-and-shutdown) renew a
running attempt's PostgreSQL lease (default 30 seconds) without changing
its number, start time or timeout. Redis connectivity is irrelevant to renewal.
Expired ownership cannot be revived. Losing ownership cancels local execution
and may leave an unresolved running attempt until scheduler recovery. Cancellation cannot
undo remote side effects. No heartbeat endpoint or ownership secrets are exposed.

### Expired leases and abandoned attempts

After [automatic recovery](execution.md#automatic-crash-recovery), the
original job ID remains valid for `GET /api/v1/jobs/{id}`. The scheduler
records `last_error=lease_expired` and preserves the attempt count. With
attempts left, the job becomes `pending` immediately and can be claimed
again before a client observes it. At the limit it becomes `dead_letter`.
The existing list status filters reflect each committed state.

The attempt history shows `abandoned` with a completion time,
`error_details=lease_expired` and null HTTP status and response excerpt.
The next claim appends a higher attempt number. Pagination remains ascending.
Internal tokens and submission identity remain private. An abandoned request
may already have succeeded remotely. Deduplicate repeated deliveries with
the stable `X-ChronoMesh-Job-ID` header. Redis loss may delay discovery but
cannot undo recovery.

### Attempt response fields

Inspect `GET /api/v1/jobs/{id}/attempts` for `http_status` (null before a
valid response), `response_excerpt` and `error_details`. The worker reads
at most 8192 bytes and closes the body. Invalid UTF-8 bytes and NUL bytes
become `?`, including incomplete UTF-8 at the boundary. Binary data is
treated the same way. Empty excerpts are null. Reaching the limit is normal
truncation. An error reading up to that limit fails the attempt even for
HTTP 200 and can leave a partial excerpt. Later stream errors are unobserved.
Errors use fixed categories such as `http_status`, `timeout`, `response_read`
and `network_policy` within 4096 bytes. The job's `last_error` records the
category on failure and clears on success.

The job transition and attempt result commit together only if the running ownership
and lease are still valid. An interrupted request may already have affected
the receiver. Lost ownership or uncertain persistence may leave a running
job until the scheduler recovers it. Stable headers and database checks cannot ensure
exactly-once external effects.

## Lists and cancellation

Both page endpoints accept `limit` (1–100, default 20) and `offset`
(0–1,000,000, default 0). Only the jobs list accepts `status`, one of
`pending`, `scheduled`, `running`, `retry_wait`, `succeeded`, `dead_letter`
or `cancelled`. Duplicate and unknown parameters are rejected.

Jobs sort by creation time descending, then UUID descending. Summaries omit
target URL, payload, method, backoff, timeout and error details. Attempts sort
by ascending attempt number. Each attempt includes ID, job ID, attempt number,
worker ID, status, start and completion times, HTTP status, error details
and response excerpt. Error text is bounded at 4096 bytes and excerpts at
8192 bytes. Internal claim tokens and submission identities are excluded.

Advance the offset by the number returned while `has_more` is true.
Concurrent inserts can shift offset pages between requests. An existing job
without attempts has an empty page. A missing job returns 404.

```json
{"jobs":[],"limit":20,"offset":0,"has_more":false}
```

```json
{"attempts":[],"limit":20,"offset":0,"has_more":false}
```

Send an empty POST to the cancellation route. A conditional update changes
`pending`, `scheduled` or `retry_wait` to `cancelled` and stamps update and
completion times. Repeated cancellation returns the original completion time.
Running, succeeded and dead-letter jobs return 409. History is preserved.

## Recurring schedules

Send the same task fields and limits as for jobs, with required
`cron_expression` and no `scheduled_at`. Supply only task fields and the
expression. The server owns the UUID, enabled flag, run times and timestamps.
Schedule creation rejects any `Idempotency-Key` header with 400. Two successful
POSTs create two independent definitions, even with identical bodies.

Use five fields in UTC, in the order minute, hour, day of month, month and day
of week. Expressions are limited to 256 bytes. robfig/cron v3 supports lists,
ranges, steps, English month and weekday abbreviations and Sunday as 0.
Seconds, timezone directives, descriptors such as `@every`, and expressions
with no computable next occurrence are rejected. The first occurrence is
strictly after the database creation timestamp.

| Expression | UTC run time |
| --- | --- |
| `*/5 * * * *` | Every five minutes |
| `0 * * * *` | Every hour on the hour |
| `0 0 * * *` | Daily at midnight |
| `0 9 * * 1-5` | Monday through Friday at 09:00 |

Create, inspect and disable a schedule in PowerShell.

```powershell
$schedules = 'http://127.0.0.1:8080/api/v1/schedules'
$body = @{
    name = 'daily-report'
    cron_expression = '0 0 * * *'
    target_url = 'https://example.org/tasks/report'
    payload = @{ report_type = 'daily' }
} | ConvertTo-Json -Depth 5
$s = Invoke-RestMethod -Method Post -Uri $schedules -ContentType 'application/json' -Body $body
$uri = "$schedules/$($s.id)"
Invoke-RestMethod -Uri $uri
Invoke-RestMethod -Uri "$($schedules)?enabled=true&limit=20&offset=0"
Invoke-RestMethod -Method Post -Uri "$uri/disable"
```

Example creation response with HTTP 201 and
`Location: /api/v1/schedules/87f314fe-8014-47e5-a965-c20d8f6242f4`

```json
{
  "id": "87f314fe-8014-47e5-a965-c20d8f6242f4",
  "name": "daily-report",
  "cron_expression": "0 0 * * *",
  "enabled": true,
  "priority": 0,
  "next_run_at": "2026-12-23T00:00:00Z",
  "last_run_at": null,
  "created_at": "2026-12-22T05:59:10Z",
  "updated_at": "2026-12-22T05:59:10Z",
  "target_url": "https://example.org/tasks/report",
  "method": "POST",
  "payload": {"report_type": "daily"},
  "max_attempts": 3,
  "initial_backoff_ms": 1000,
  "max_backoff_ms": 60000,
  "timeout_ms": 300000
}
```

List responses contain `schedules`, `limit`, `offset` and `has_more`.
Each summary includes the first nine fields above, through `updated_at`.
Ordering is newest first with descending UUID as the tie-breaker. The same
pagination bounds and offset caveats apply as for jobs. Use `enabled=true`
or `enabled=false` to filter. Omitting it lists both.

Each due occurrence creates one pending job carrying the task settings.
Job detail includes `schedule_id` and immutable `occurrence_at` for these jobs.
`last_run_at` tracks the last materialized occurrence, even while the job is
pending. It does not indicate task execution. The next time advances from
the previous occurrence. After downtime each scheduler catches up one
occurrence per selected schedule per pass. See [scheduler behavior](execution.md#scheduling).

Send an empty POST to disable. Repetition preserves the disabled state and
update timestamp. An occurrence already holding the lock can commit first.
After disable commits no further occurrences are generated. Existing jobs
remain cancellable through their job endpoint. To change a definition, disable
it and create a new schedule. There is no delete or re-enable operation.

## API errors

```json
{"error":{"code":"invalid_request","message":"max_attempts must be between 1 and 100"}}
```

| Status | Code | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | Invalid input, cron, UUID, pagination or task payload |
| 404 | `not_found` | Missing job, missing schedule or unknown API route |
| 405 | `method_not_allowed` | See the Allow header |
| 409 | `conflict` | State prevents cancellation or replay |
| 409 | `idempotency_conflict` | Changed or unverifiable keyed submission, or different replay source |
| 413 | `payload_too_large` | Body exceeds 2 MiB for submission or 1 KiB for replay |
| 415 | `unsupported_media_type` | Missing or unsupported JSON content type |
| 500 | `internal_error` | Unexpected failure or incomplete operation, including a deadline without confirmed database unavailability |
| 503 | `database_unavailable` | Database connection failure or explicit unavailability signal |
