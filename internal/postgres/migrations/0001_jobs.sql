CREATE TABLE recurring_schedules (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL CHECK (btrim(name) <> ''),
    target_url text NOT NULL CHECK (target_url ~* '^https?://[^[:space:]]+$'),
    method text NOT NULL CHECK (method ~ '^[A-Z]+$'),
    payload jsonb NOT NULL CHECK (octet_length(payload::text) <= 1048576),
    priority integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL CHECK (max_attempts BETWEEN 1 AND 100),
    initial_backoff_ms bigint NOT NULL CHECK (initial_backoff_ms > 0),
    max_backoff_ms bigint NOT NULL CHECK (max_backoff_ms BETWEEN initial_backoff_ms AND 86400000),
    timeout_ms bigint NOT NULL CHECK (timeout_ms BETWEEN 1 AND 86400000),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    cron_expression text NOT NULL CHECK (btrim(cron_expression) <> ''),
    enabled boolean NOT NULL DEFAULT true,
    next_run_at timestamptz NOT NULL,
    last_run_at timestamptz
);

CREATE TABLE jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL CHECK (btrim(name) <> ''),
    target_url text NOT NULL CHECK (target_url ~* '^https?://[^[:space:]]+$'),
    method text NOT NULL CHECK (method ~ '^[A-Z]+$'),
    payload jsonb NOT NULL CHECK (octet_length(payload::text) <= 1048576),
    priority integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL CHECK (max_attempts BETWEEN 1 AND 100),
    initial_backoff_ms bigint NOT NULL CHECK (initial_backoff_ms > 0),
    max_backoff_ms bigint NOT NULL CHECK (max_backoff_ms BETWEEN initial_backoff_ms AND 86400000),
    timeout_ms bigint NOT NULL CHECK (timeout_ms BETWEEN 1 AND 86400000),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL CHECK (status IN
        ('scheduled','pending','running','retry_wait','succeeded','dead_letter','cancelled')),
    scheduled_at timestamptz NOT NULL DEFAULT now(),
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count BETWEEN 0 AND max_attempts),
    idempotency_key text UNIQUE CHECK (btrim(idempotency_key) <> '' AND octet_length(idempotency_key) <= 256),
    schedule_id uuid REFERENCES recurring_schedules(id),
    occurrence_at timestamptz,
    worker_id text CHECK (btrim(worker_id) <> ''),
    claim_token uuid,
    lease_expires_at timestamptz,
    last_error text CHECK (octet_length(last_error) <= 4096),
    completed_at timestamptz CHECK (completed_at >= created_at),
    UNIQUE (schedule_id, occurrence_at),
    CHECK ((schedule_id IS NULL) = (occurrence_at IS NULL)),
    CHECK ((status = 'running' AND worker_id IS NOT NULL AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR (status <> 'running' AND worker_id IS NULL AND claim_token IS NULL AND lease_expires_at IS NULL)),
    CHECK ((status IN ('succeeded','dead_letter','cancelled')) = (completed_at IS NOT NULL))
);

CREATE FUNCTION protect_occurrence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.schedule_id, NEW.occurrence_at) IS DISTINCT FROM (OLD.schedule_id, OLD.occurrence_at) THEN
        RAISE EXCEPTION 'immutable recurring occurrence' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER jobs_occurrence_identity BEFORE UPDATE OF schedule_id, occurrence_at ON jobs
    FOR EACH ROW EXECUTE FUNCTION protect_occurrence();

CREATE TABLE job_attempts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id uuid NOT NULL REFERENCES jobs(id),
    attempt_number integer NOT NULL CHECK (attempt_number BETWEEN 1 AND 100),
    worker_id text NOT NULL CHECK (btrim(worker_id) <> ''),
    claim_token uuid NOT NULL,
    status text NOT NULL CHECK (status IN ('running','succeeded','failed','abandoned')),
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz CHECK (completed_at >= started_at),
    http_status smallint CHECK (http_status BETWEEN 100 AND 599),
    error_details text CHECK (octet_length(error_details) <= 4096),
    response_excerpt text CHECK (octet_length(response_excerpt) <= 8192),
    UNIQUE (job_id, attempt_number),
    CHECK ((status = 'running') = (completed_at IS NULL))
);

-- Queue scans, with stable ordering for ties.
CREATE INDEX jobs_pending ON jobs (priority DESC, scheduled_at, id) WHERE status = 'pending';
CREATE INDEX jobs_due ON jobs (status, scheduled_at, id) WHERE status IN ('scheduled','retry_wait');
CREATE INDEX jobs_expiring ON jobs (lease_expires_at, id) WHERE status = 'running';
CREATE INDEX schedules_due ON recurring_schedules (next_run_at, id) WHERE enabled;

-- Newest first, either globally or within one status.
CREATE INDEX jobs_recent ON jobs (created_at DESC, id DESC);
CREATE INDEX jobs_status_recent ON jobs (status, created_at DESC, id DESC);
-- UNIQUE (job_id, attempt_number) already supports ordered history reads.
