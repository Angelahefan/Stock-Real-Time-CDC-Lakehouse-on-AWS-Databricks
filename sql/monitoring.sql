-- Failed pipeline runs in the last 24 hours.
-- Phase 1: query only; the ops.pipeline_runs table is created in Phase 5.
SELECT *
FROM asx_dev.ops.pipeline_runs
WHERE status = 'FAILED'
  AND started_at > current_timestamp() - INTERVAL 24 HOURS
ORDER BY started_at DESC;
