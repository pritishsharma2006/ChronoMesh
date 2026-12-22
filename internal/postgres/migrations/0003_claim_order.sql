-- The old non-unique queue index omits created_at. No other repository
-- query needs its (scheduled_at, id) tie order. Keep the same pending scope.
CREATE INDEX jobs_pending_ordered ON jobs (priority DESC, scheduled_at, created_at, id)
    WHERE status = 'pending';
DROP INDEX jobs_pending;
ALTER INDEX jobs_pending_ordered RENAME TO jobs_pending;
