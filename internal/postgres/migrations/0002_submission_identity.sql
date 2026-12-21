-- Existing keys have no verifiable original request. Their identity stays NULL.
ALTER TABLE jobs ADD COLUMN submission_identity jsonb,
    ADD CONSTRAINT identity_requires_key CHECK (submission_identity IS NULL OR idempotency_key IS NOT NULL);

CREATE FUNCTION protect_submission() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key
       OR NEW.submission_identity IS DISTINCT FROM OLD.submission_identity THEN
        RAISE EXCEPTION 'immutable submission identity' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER jobs_submission_identity BEFORE UPDATE OF idempotency_key, submission_identity ON jobs
    FOR EACH ROW EXECUTE FUNCTION protect_submission();
