INSERT INTO job_attempts(job_id,attempt_number,worker_id,claim_token,status,started_at,completed_at)
SELECT id,n,'owner',CASE WHEN status='running' AND n=attempt_count THEN claim_token ELSE gen_random_uuid() END,
 CASE WHEN n=attempt_count AND status IN ('running','succeeded') THEN status ELSE 'failed' END,
 created_at+n*interval '5 seconds',
 CASE WHEN status<>'running' OR n<>attempt_count THEN created_at+n*interval '5 seconds'+interval '1 second' END
FROM jobs CROSS JOIN LATERAL generate_series(1,attempt_count) n
