-- One MVCC snapshot. Expired but unrecovered ownership remains valid history.
WITH history AS (
 SELECT job_id,count(*) n,min(attempt_number) lo,max(attempt_number) hi,
 count(DISTINCT attempt_number) numbers,count(DISTINCT claim_token) tokens,
 count(*) FILTER (WHERE status='running') active
 FROM job_attempts GROUP BY job_id
), checks AS (
 SELECT j.id, CASE
 WHEN (j.status='running') IS DISTINCT FROM
      (j.worker_id IS NOT NULL AND j.claim_token IS NOT NULL AND j.lease_expires_at IS NOT NULL)
   OR (j.status<>'running' AND num_nonnulls(j.worker_id,j.claim_token,j.lease_expires_at)>0)
 THEN 'ownership fields'
 WHEN coalesce(h.active,0)<>(j.status='running')::int OR
   (j.status='running' AND (a.status,a.worker_id,a.claim_token)
    IS DISTINCT FROM ('running'::text,j.worker_id,j.claim_token)) THEN 'running pair'
 WHEN j.attempt_count<>coalesce(h.n,0) OR h.lo<>1 OR h.n<>h.hi OR h.n<>h.numbers
   OR h.tokens<>h.n OR j.attempt_count>j.max_attempts THEN 'history'
 WHEN (j.status IN ('cancelled','succeeded','dead_letter'))<>(j.completed_at IS NOT NULL)
   OR j.completed_at<j.created_at OR (j.status='succeeded' AND a.status IS DISTINCT FROM 'succeeded')
   OR (j.status='dead_letter' AND coalesce(a.status,'') NOT IN ('failed','abandoned')) THEN 'terminal'
 WHEN j.status='retry_wait' AND (a.status IS DISTINCT FROM 'failed' OR
   j.attempt_count>=j.max_attempts OR j.scheduled_at<=a.completed_at) THEN 'retry'
 WHEN (r.replay_job_id IS NULL)<>(j.replayed_from_job_id IS NULL) OR
  (r.replay_job_id IS NOT NULL AND (p.status IS DISTINCT FROM 'dead_letter' OR
   num_nonnulls(j.schedule_id,j.idempotency_key,j.submission_identity)>0 OR
   (p.name,p.target_url,p.method,p.payload,p.priority,p.timeout_ms,p.max_attempts,p.initial_backoff_ms,p.max_backoff_ms)
   IS DISTINCT FROM
   (j.name,j.target_url,j.method,j.payload,j.priority,j.timeout_ms,j.max_attempts,j.initial_backoff_ms,j.max_backoff_ms)))
 THEN 'replay'
 END violation
 FROM jobs j LEFT JOIN history h ON h.job_id=j.id
 LEFT JOIN job_attempts a ON a.job_id=j.id AND a.attempt_number=j.attempt_count
 LEFT JOIN replay_requests r ON r.replay_job_id=j.id
 LEFT JOIN jobs p ON p.id=j.replayed_from_job_id
)
SELECT violation FROM checks WHERE violation IS NOT NULL
UNION ALL SELECT 'attempt timing' FROM job_attempts
 WHERE (status='running')<>(completed_at IS NULL) OR completed_at<started_at
UNION ALL SELECT 'duplicate occurrence' FROM jobs WHERE schedule_id IS NOT NULL
 GROUP BY schedule_id,occurrence_at HAVING count(*)>1
UNION ALL SELECT 'cursor without occurrence' FROM recurring_schedules s
 WHERE s.last_run_at IS NOT NULL AND (s.next_run_at<=s.last_run_at OR
 NOT EXISTS (SELECT FROM jobs WHERE schedule_id=s.id AND occurrence_at=s.last_run_at))
UNION ALL SELECT 'key mapping' FROM jobs WHERE idempotency_key IS NOT NULL
 GROUP BY idempotency_key HAVING count(*)>1
LIMIT 1
