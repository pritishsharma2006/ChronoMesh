# Security boundaries

ChronoMesh assumes trusted operators, submitters and destinations. Anyone
who can reach the API can submit work, read payloads and response excerpts,
cancel eligible jobs, disable schedules and replay dead letters. There is no
built-in authentication, authorization, rate limiting or tenant separation.

## Before exposing a listener

- Keep API and metrics addresses on loopback unless access is explicitly
  controlled. Terminate TLS and enforce authentication, authorization and
  request limits at a trusted gateway. Restrict direct access around it.
- Keep PostgreSQL and Redis on private networks. Use separate credentials
  per environment, verify server identity and protect traffic with TLS.
  The bundled Compose setup uses development credentials, plaintext
  PostgreSQL and unauthenticated Redis. Never use those settings on a
  shared network. The application role needs schema privileges to run
  [migrations](docs/execution.md#persistence-and-migrations).
- Redis messages are untrusted wake-up hints. They cannot authorize a
  claim, but unwanted publications can increase database traffic. Restrict
  publishing and subscriptions to the intended channel.
- Limit scrape access to trusted collectors. Keep Prometheus private.
  Require authenticated Grafana access and a unique admin secret. The
  [monitoring demo](docs/observability.md#optional-monitoring-stack) exposes
  local test ports and uses ephemeral storage.
- Keep secrets out of URLs submitted as tasks, payloads, examples, logs,
  screenshots and issue reports. Protect database backups and restrict
  access to job history. Do not commit deployment environment files.

## Outbound HTTP and SSRF

The API checks URL syntax. The [worker](internal/worker/network.go) validates
the destination at execution. It checks every DNS answer and dials a numeric
address from that set. The original host is used for HTTP and TLS. Redirects
are not followed. Special-use addresses are restricted. Private and loopback
destinations require an exact trusted literal IP and port exception.

`WORKER_ALLOWLIST` adds exceptions. It does **not** limit otherwise permitted
public destinations. Only add dedicated receivers you control. Never add
administrative, metadata or database endpoints. Use an egress firewall or
isolated worker network to restrict reachable services. See the
[destination policy](docs/execution.md#http-and-network-policy) for details.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting option if available. Otherwise
request a private reporting channel without posting exploit details or real
data. Include the affected revision, configuration with secrets removed,
impact and a minimal reproduction using a disposable environment.
