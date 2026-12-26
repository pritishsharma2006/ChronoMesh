# Operating ChronoMesh

## Listeners and probes

Each executable creates a private Prometheus registry after opening PostgreSQL and
running migrations. An operation context carries that registry through API handlers,
worker cleanup and background loops. No Prometheus server or Grafana instance is
required. Bind failures stop startup. A failed scrape or subsequent listener error
does not reverse a commit or decide whether to execute a job.

```dotenv
METRICS_ENABLED=true
API_METRICS_ADDR=127.0.0.1:9091
SCHEDULER_METRICS_ADDR=127.0.0.1:9092
WORKER_METRICS_ADDR=127.0.0.1:9093
METRICS_SNAPSHOT_INTERVAL=15s
METRICS_SNAPSHOT_TIMEOUT=2s
```

Use explicit IP literals and ports 1–65535. An omitted host is rejected. Set
`METRICS_ENABLED=false` to disable the registry, snapshot and operational server
in that process. The public API probes remain available. In another PowerShell
terminal give a second worker its own port, for example

```powershell
$env:WORKER_METRICS_ADDR = '127.0.0.1:9094'
go run ./cmd/worker
```

A second scheduler can use `SCHEDULER_METRICS_ADDR=127.0.0.1:9095`.
Each operational listener serves GET and HEAD on these paths.

| Path | Meaning |
| --- | --- |
| `/metrics` | Prometheus exposition. Four concurrent scrapes maximum and a four-second handler timeout. |
| `/healthz` | HTTP 200 when the process can answer. No dependency probes. |
| `/readyz` | HTTP 200 after role initialization with a successful PostgreSQL ping bounded to two seconds. Otherwise 503 while serving. |

The public API retains its JSON probes and exposes no metrics route. Readiness
does not test Redis, target reachability, queue progress or snapshot freshness.
Use phase timestamps and worker activity to diagnose stalled progress.

## Optional monitoring stack

For a complete disposable example on Windows use Docker Desktop in Linux mode,
Go 1.26.12 and PowerShell 7.4+ from the repository root. Use a fresh process.

```powershell
pwsh -NoProfile -File ./docs/observability-demo.ps1 -Explore
```

The script builds Linux executables, starts a separate Compose project and
allowlists only the literal private receiver address. It checks the four scrape
targets, a long execution, retry, dead letter and replay. Omit `-Explore` for
automatic teardown. With exploration enabled, choose a temporary admin password,
open [Prometheus](http://127.0.0.1:19090/targets) and
[Grafana](http://127.0.0.1:13000/d/chronomesh) (user `admin`), then press Enter
to tear down the project. Ports 18080, 19090–19094 and 13000 must be free.
The demo uses disposable memory-backed storage. Stopping its database discards
its contents. Do not point it at development services.

[compose.yml](../deploy/observability/compose.yml) can also run separately.
Start Prometheus with `docker compose -p cm-monitor -f deploy/observability/compose.yml up -d`.
Add `--profile dashboard` before `up` and set `CM_GRAFANA_PASSWORD` for Grafana.
The provisioned datasource uses Compose DNS. The dashboard imports automatically.
Monitoring storage is ephemeral. Use the same project and files with `down` to stop.

Connect application containers to the project bridge with DNS aliases
`api`, `scheduler`, `worker-a`, `worker-b` as in
[demo.yml](../deploy/observability/demo.yml). They explicitly bind operational
ports inside their containers. Host publications are loopback only. A standalone
stack without these targets reports them down. With native Windows executables,
prefer native Prometheus with targets changed to loopback including the second
worker on 9094. Docker Desktop's `host.docker.internal` requires a reachable host
interface and appropriate firewall restrictions. A host loopback listener alone
is insufficient.

## Metric catalog

Each registry also includes the official Go runtime and supported process
collectors. Prometheus supplies `job`, `instance` and `up`. Use distinct scrape
targets per process. Scalar collectors shared by roles can show zero on
unrelated roles. Filter by scrape job. Labeled series appear on first use.
Histograms expose `_bucket` with `le`, `_sum` and `_count`. Durations are seconds.

| Family | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `chronomesh_http_requests_total` | Counter | method, route, class | Public requests completed |
| `chronomesh_http_request_duration_seconds` | Histogram | method, route | Public request duration including response writes |
| `chronomesh_http_requests_in_flight` | Gauge | - | Public requests in progress |
| `chronomesh_job_submissions_total` | Counter | outcome | Submission decisions |
| `chronomesh_job_cancellations_total` | Counter | - | Jobs newly cancelled |
| `chronomesh_job_replays_total` | Counter | outcome | Replay decisions |
| `chronomesh_worker_capacity` | Gauge | - | Configured execution slots |
| `chronomesh_worker_active_jobs` | Gauge | - | Occupied slots including completion |
| `chronomesh_jobs_claimed_total` | Counter | - | Confirmed claimed jobs |
| `chronomesh_job_executions_started_total` | Counter | - | HTTP executor invocations |
| `chronomesh_job_executions_total` | Counter | outcome | HTTP executor results before persistence |
| `chronomesh_job_execution_duration_seconds` | Histogram | - | HTTP executor duration |
| `chronomesh_job_completions_total` | Counter | status | Confirmed completion decisions |
| `chronomesh_worker_ownership_losses_total` | Counter | reason | Ownership lost or local safety cutoff |
| `chronomesh_worker_completion_failures_total` | Counter | - | Unconfirmed persistence excluding ownership loss |
| `chronomesh_job_retries_scheduled_total` | Counter | - | Confirmed retry waits |
| `chronomesh_job_retries_promoted_total` | Counter | - | Retry waits returned to pending |
| `chronomesh_jobs_dead_lettered_total` | Counter | source | Confirmed transitions to dead letter |
| `chronomesh_retry_delay_seconds` | Histogram | - | Persisted retry delay |
| `chronomesh_scheduler_passes_total` | Counter | operation, outcome | Scheduler phase invocations completed |
| `chronomesh_scheduler_operation_duration_seconds` | Histogram | operation | Scheduler phase duration |
| `chronomesh_scheduler_jobs_promoted_total` | Counter | - | Scheduled jobs promoted |
| `chronomesh_scheduler_occurrences_created_total` | Counter | - | Committed recurring occurrences including partial batches |
| `chronomesh_scheduler_errors_total` | Counter | operation | Failed scheduler phases |
| `chronomesh_scheduler_last_success_timestamp_seconds` | Gauge | operation | Last successful phase end in Unix seconds |
| `chronomesh_lease_renewals_total` | Counter | outcome | Lease renewal calls completed |
| `chronomesh_lease_renewal_duration_seconds` | Histogram | - | Lease renewal duration |
| `chronomesh_expired_jobs_recovered_total` | Counter | status | Committed expired lease recovery by destination |
| `chronomesh_job_attempts_abandoned_total` | Counter | - | Confirmed abandoned attempts |
| `chronomesh_db_operations_total` | Counter | operation, outcome | Repository calls completed |
| `chronomesh_db_operation_duration_seconds` | Histogram | operation | Repository call duration including pool wait |
| `chronomesh_redis_notifications_published_total` | Counter | outcome | Publication calls completed |
| `chronomesh_redis_notifications_received_total` | Counter | outcome | Subscription messages |
| `chronomesh_redis_subscription_connected` | Gauge | - | Acknowledged Redis subscription active |
| `chronomesh_redis_reconnections_total` | Counter | - | Re-established subscriptions after first connection |
| `chronomesh_worker_wakeups_total` | Counter | trigger | Claim scans by dispatcher trigger |
| `chronomesh_db_snapshot_refresh_duration_seconds` | Histogram | - | Snapshot refresh duration including failed attempts |
| `chronomesh_db_pool_connections` | Gauge | - | Acquired, idle and constructing connections |
| `chronomesh_db_pool_acquired` | Gauge | - | Checked out connections |
| `chronomesh_db_pool_idle` | Gauge | - | Idle connections |
| `chronomesh_db_pool_max` | Gauge | - | Configured per-process pool limit |
| `chronomesh_db_pool_acquires_total` | Counter | - | Successful pool acquisitions |
| `chronomesh_db_pool_waits_total` | Counter | - | Successful acquisitions that waited because no connection was idle |
| `chronomesh_db_pool_wait_seconds_total` | Counter | - | Cumulative wait time for those successful acquisitions |
| `chronomesh_db_pool_cancelled_total` | Counter | - | Cancelled acquisitions |
| `chronomesh_jobs_by_status` | Gauge | status | Global job counts at the last successful refresh |
| `chronomesh_eligible_pending_jobs` | Gauge | - | Due pending rows with attempts remaining |
| `chronomesh_oldest_eligible_pending_age_seconds` | Gauge | - | Database time minus oldest eligible scheduled time, zero when empty |
| `chronomesh_expired_running_leases` | Gauge | - | Running jobs whose lease has expired |
| `chronomesh_db_snapshot_refresh_success` | Gauge | - | Latest refresh succeeded (1), failed or no result yet (0) |
| `chronomesh_db_snapshot_last_success_timestamp_seconds` | Gauge | - | Unix time of last successful refresh |

### Label domains

- HTTP methods are GET, POST, HEAD, PUT, DELETE, OPTIONS, PATCH or OTHER.
  Routes are the registered [API templates](api.md), public probes or
  `unknown`. Class is 1xx through 5xx. Duration omits the class dimension.
- Submission and replay use created, idempotent or conflict. A repeated
  cancellation increments no transition counter.
- Execution outcomes are success, invalid (malformed executor result),
  invalid_task, network_policy, dns_failure, tls_failure, connection_failure,
  http_status, response_read, timeout, interrupted or insufficient_lease.
  An invocation can fail validation before sending bytes. A claim interrupted
  before executor invocation contributes no execution. Completion status is
  succeeded, retry_wait or dead_letter. Dead-letter source is execution or recovery.
- Loss reasons are completion, renewal (includes unsafe renewal failure) or
  deadline. Lease renewal results are success, ownership_lost, timeout, cancelled,
  unavailable, unconfirmed or internal. Recovery status is pending or dead_letter.
- Scheduler operations are delayed, retry, recurring and recovery. Database
  operations include those four plus submit, get, cancel, summaries, attempts,
  deadletters, deadletter, replay, schedule_create, schedule_list, schedule_get,
  schedule_disable, claim, complete and renew. They measure logical repository
  calls at the application boundary. Errors include expected conflicts and
  missing rows. Scheduler, database and publication outcomes are success or error.
- Redis messages are valid or ignored. Wakeups are notification (including
  subscription catch-up) or poll (including initial and slot refill scans).
  Counts reflect actual dispatcher scans after coalescing.
- Global status values are scheduled, pending, running, retry_wait, succeeded,
  dead_letter and cancelled.

## Interpreting results

Process counters reset on restart. Apply rate before summing across processes.
PostgreSQL remains authoritative. A crash between commit and recording can lose
an observation. A lost commit acknowledgement is unconfirmed. HTTP success,
completion success and downstream business effects are distinct. An interrupted
attempt may already have changed an external system. Only acknowledged batch
transitions count. Recurring materialization counts each committed occurrence
even when a later one fails. Retry delay is the persisted jittered delay.

Only APIs collect global job gauges. One statement scans jobs immediately,
then waits the configured interval (1s–1h) after each attempt. A timeout
(10ms–30s) bounds acquisition and query. The database clock defines queue age
and lease expiry. The API publishes an immutable sample atomically. A scrape
reads that cache and local pgxpool statistics without querying PostgreSQL.
Before first success, job samples and the last success timestamp are absent.
On failure, the previous sample remains with refresh success zero. Check both
age and success. The dashboard excludes samples older than 45 seconds for
queue panels. Adjust that threshold for longer intervals. Each API replica
incurs one scan per refresh. Select one fresh replica or use max across fresh
replicas as an approximation. **Never sum replicas of a global gauge.**

### Example queries

```promql
sum by (status) (rate(chronomesh_job_completions_total[5m]))
histogram_quantile(0.95, sum by (le) (rate(chronomesh_job_execution_duration_seconds_bucket[5m])))
chronomesh_worker_active_jobs{job="worker"} / chronomesh_worker_capacity{job="worker"}
max by (status) (
  chronomesh_jobs_by_status
  and on(job,instance) (chronomesh_db_snapshot_refresh_success == 1)
  and on(job,instance) (time() - chronomesh_db_snapshot_last_success_timestamp_seconds < 45)
)
time() - chronomesh_scheduler_last_success_timestamp_seconds
sum by (instance) (rate(chronomesh_db_pool_wait_seconds_total[5m]))
```

## Shutdown and troubleshooting

On cancellation readiness closes and operational listeners drain concurrently
with application shutdown. A closed listener can refuse connections instead of
returning 503. Snapshot work and Redis subscriptions receive cancellation.
The API stops accepting requests and drains outstanding handlers. The scheduler
stops starting phases. The worker stops dispatching and starts its shutdown
budget at cancellation even during a claim. Active executions retain heartbeats.
The last fifth of the budget, capped at two seconds, is reserved for bounded
persistence. Completion is also limited by confirmed ownership and ten seconds.
Unconfirmed work remains subject to lease recovery. Dependent work is joined
before closing pools. Allow an external grace period longer than SHUTDOWN_TIMEOUT
for final resource cleanup.

- A stale snapshot or failed readiness warrants checking PostgreSQL connectivity,
  pool wait counters and query time. Exact counts scan the table. Increase the
  interval for large histories and investigate repeated timeouts.
- A disconnected subscription with healthy polling indicates degraded wakeup
  latency. Check Redis connectivity and channel agreement. Disabled Redis also
  shows zero connected subscriptions.
- For missing metrics, check listener conflicts, scrape targets, role filters,
  availability and whether the event has occurred yet. Inspect structured logs
  for role, worker, failure category and shutdown phase.
- Use trusted internal networks and external access controls. Metrics expose
  workload and runtime information. There is no application authentication.
  Do not publish these ports to the internet. Never add identifiers, addresses,
  credentials, task data or raw errors as labels.
