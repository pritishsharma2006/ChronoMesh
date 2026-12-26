# Release notes

## 1.0.0 (unreleased)

ChronoMesh runs scheduled HTTP work using three Go executables backed by
PostgreSQL. See [installation](README.md#run-locally) and the
[API contract](docs/api.md) for a first run.

### Included

- Submit, inspect, list and cancel eligible jobs. Schedule future jobs or
  create recurring schedules with five-field UTC cron expressions.
- Run independent schedulers and bounded worker pools. PostgreSQL transactions
  pair claims with attempts and fence renewal and completion by ownership.
- Retry eligible failures with capped exponential backoff and jitter. Recover
  expired leases, inspect abandoned attempts and replay dead letters as
  separate jobs using idempotency keys.
- Use optional Redis Pub/Sub to wake workers between polls. Inspect health,
  readiness, JSON logs and Prometheus metrics. A Grafana dashboard is included.

### Deployment and verification

Start with PostgreSQL 17 and a role authorized to create schema objects.
All three executables apply missing migrations 0001–0004 under an advisory
lock. Back up existing databases before upgrading and allow for index-build
locks. Redis 7 is optional. The local Compose file starts infrastructure only.

The [test suite](docs/reliability.md) checks concurrent claims, retry timing,
lost completion acknowledgements, stale owners, worker crashes and dependency
interruptions. The [benchmark report](docs/benchmarks.md) describes local
measurement boundaries and variability.

### Limitations

Use a trusted network. There is no built-in authentication, authorization or
tenant isolation. Enforce an outbound network policy for workers. A lease
protects database ownership but cannot retract an external request. Design
handlers for duplicate delivery and reconcile ambiguous outcomes. Scheduling
is poll-based. Database availability, backups and retention are operator
responsibilities.
