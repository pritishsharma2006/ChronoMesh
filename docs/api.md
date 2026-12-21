# ChronoMesh job API

CP-03 stores jobs and supports cancellation. It does not send requests to
targets, promote scheduled jobs or execute retries. See [local setup](../README.md#run-locally)
to start PostgreSQL and the server.

**Trusted deployments only.** The default listener is `127.0.0.1:8080`. There
is no authentication, authorization or tenant isolation. Anyone with access
can read job details, including target URLs and payloads, and cancel jobs.
Do not expose the API to the public internet without access controls. Avoid
putting secrets into URLs and payloads. URL syntax checks provide no SSRF
protection. DNS and network policy, redirects and outbound limits are deferred
to execution time.

## Routes

| Method and path | Successful result |
| --- | --- |
| `POST /api/v1/jobs` | 201 and a job with a Location header, or 200 and the current job on replay |
| `GET /api/v1/jobs` | 200 and a page of summaries |
| `GET /api/v1/jobs/{id}` | 200 and a job |
| `POST /api/v1/jobs/{id}/cancel` | 200 and the cancelled job |
| `GET /api/v1/jobs/{id}/attempts` | 200 and a page of attempts |
| `GET /healthz` | 200 while the HTTP process is live |
| `GET /readyz` | 200 if PostgreSQL responds within two seconds, otherwise 503 |

Use a hyphenated UUID for `{id}`. Go also accepts HEAD on GET routes.
Responses use `application/json`. Job requests return an `X-Request-ID` header
for matching structured logs. Database calls inherit the request context with
a five-second deadline from handler entry. Neither probe requires Redis.

## PowerShell walkthrough

Run in a second terminal. Reuse the same key and body for a retry.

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
A scheduled job stays scheduled in CP-03 even after its due time.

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

## Job API errors

```json
{"error":{"code":"invalid_request","message":"max_attempts must be between 1 and 100"}}
```

| Status | Code | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | Invalid input, UUID, pagination or task payload |
| 404 | `not_found` | Missing job or unknown API route |
| 405 | `method_not_allowed` | See the Allow header |
| 409 | `conflict` | State prevents cancellation |
| 409 | `idempotency_conflict` | Changed or unverifiable keyed submission |
| 413 | `payload_too_large` | Request body exceeds 2 MiB |
| 415 | `unsupported_media_type` | Missing or unsupported submission content type |
| 500 | `internal_error` | Unexpected failure or incomplete operation, including a deadline without confirmed database unavailability |
| 503 | `database_unavailable` | Database connection failure or explicit unavailability signal |
