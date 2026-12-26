# Contributing to ChronoMesh

Start with the [local example](README.md#quick-start). Keep changes focused
and describe the behavior before and after the change, how it was verified
and any migration or operational impact.

## Local checks

Use Go 1.26.12 and a C compiler compatible with the Go race detector. Follow
the [isolated PostgreSQL and Redis instructions](README.md#isolated-postgresql-and-redis-tests-powershell).
Without both test URLs a green unit test run can include skipped integrations.
Never point test helpers at development data.

```sh
gofmt -l .
go mod verify
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
go build ./...
git diff --check
```

For ownership, shutdown or coordination changes, run the [distributed
fault suite](docs/reliability.md#running-the-tests). For performance claims
include the [workload and measured trials](docs/benchmarks.md#reproduce),
including failed attempts and measurement boundaries.

## Review checklist

- Keep state changes transactional. Test the job and attempt together,
  including lost ownership and rollback. Do not rely on a Redis notification
  as proof that work exists.
- Add a new numbered [migration](internal/postgres/migrations/) for schema
  changes. Preserve applied files. Describe locking and upgrades.
- Keep HTTP target validation and response limits intact. Use controlled
  local receivers in tests. Follow the [security guidance](SECURITY.md)
  for private reports.
- Update the API reference, environment example and operations guide when
  changing their interfaces. Keep binaries, profiles, logs and credentials
  out of patches.
