-- Fixed proportions. Each prior failed attempt has its own token.
WITH fixture AS (
 SELECT i, CASE
 WHEN i%100 < 5 THEN 'pending'
 WHEN i%100 < 10 THEN 'scheduled'
 WHEN i%100 < 15 THEN 'retry_wait'
 WHEN i%100 < 20 THEN 'running'
 WHEN i%100 < 25 THEN 'dead_letter'
 ELSE 'succeeded' END AS state,
 now() - (i%3600 + 120)*interval '1 second' AS born
 FROM generate_series(1,$1::int) i
)
INSERT INTO jobs(name,target_url,method,payload,priority,max_attempts,initial_backoff_ms,max_backoff_ms,timeout_ms,
 created_at,updated_at,scheduled_at,status,attempt_count,completed_at,worker_id,claim_token,lease_expires_at)
SELECT i::text,'https://example.org','POST','{"value":42}',i%7,3,200,1000,30000,
 born,born+interval '30 seconds',
 CASE WHEN state IN ('retry_wait','scheduled') THEN now()-interval '5 seconds' ELSE born END,
 state, CASE WHEN state IN ('scheduled','pending') THEN 0 WHEN state='dead_letter' THEN 3
 WHEN state='retry_wait' THEN 1 ELSE 1+(i%3=0)::int END,
 CASE WHEN state IN ('succeeded','dead_letter') THEN born+interval '30 seconds' END,
 CASE WHEN state='running' THEN 'owner' END,
 CASE WHEN state='running' THEN gen_random_uuid() END,
 CASE WHEN state='running' THEN now()+CASE WHEN i%100<18 THEN interval '-1 minute' ELSE interval '1 hour' END END
FROM fixture
