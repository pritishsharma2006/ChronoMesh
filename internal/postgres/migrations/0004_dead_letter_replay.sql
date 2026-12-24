ALTER TABLE jobs
    ADD COLUMN replayed_from_job_id uuid REFERENCES jobs(id) ON DELETE RESTRICT,
    ADD CONSTRAINT replay_is_independent CHECK (
        replayed_from_job_id IS NULL OR
        (replayed_from_job_id <> id AND schedule_id IS NULL AND idempotency_key IS NULL)
    );

CREATE FUNCTION protect_replay_source() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.replayed_from_job_id IS DISTINCT FROM OLD.replayed_from_job_id THEN
        RAISE EXCEPTION 'immutable replay source' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER jobs_replay_source BEFORE UPDATE OF replayed_from_job_id ON jobs
    FOR EACH ROW EXECUTE FUNCTION protect_replay_source();

CREATE INDEX jobs_replay_source_idx ON jobs (replayed_from_job_id)
    WHERE replayed_from_job_id IS NOT NULL;
CREATE INDEX jobs_dead_letter ON jobs (completed_at DESC, id DESC)
    WHERE status = 'dead_letter';

-- Reserve the key and new UUID first. The referenced job must exist at commit.
-- Its immutable parent identifies the source without duplicating that mapping.
CREATE TABLE replay_requests (
    replay_key text PRIMARY KEY CHECK (btrim(replay_key) <> '' AND octet_length(replay_key) <= 256),
    replay_job_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid()
        REFERENCES jobs(id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED
);
