-- Failed pipeline runs in the last 24 hours.
-- Phase 1: query only; the ops.pipeline_runs table is created in Phase 5.
SELECT *
FROM asx_dev.ops.pipeline_runs
WHERE status = 'FAILED'
  AND started_at > current_timestamp() - INTERVAL 24 HOURS
ORDER BY started_at DESC;

-- Phase 4: NEW quarantine rows awaiting review (read-only).
SELECT quarantine_id, topic, partition, offset, failed_rules,
       error_details, detected_at
FROM asx_dev.ops.quarantine
WHERE status = 'NEW'
ORDER BY detected_at DESC;

-- Phase 4: quarantine counts by status and most common failed rule.
SELECT status, COUNT(*) AS rows
FROM asx_dev.ops.quarantine
GROUP BY status
ORDER BY rows DESC;

-- Phase 4: latest DQ evaluation per dataset and rule (FAIL/WARN only).
SELECT dataset, rule_name, evaluated_rows, failed_rows, rejected_rows,
       evaluated_at, status
FROM asx_dev.ops.dq_results
WHERE status IN ('FAIL', 'WARN')
ORDER BY evaluated_at DESC
LIMIT 100;

-- Phase 4: Gold gate decisions that blocked a publish (FAIL/ERROR),
-- and PASS gates never marked published (write succeeded but the
-- published_at mark did not land — investigate before re-running).
SELECT gate_id, consumer_name, source_version_start, source_version_end,
       candidate_id, status, evaluated_at, published_at
FROM asx_dev.ops.dq_gate_results
WHERE status IN ('FAIL', 'ERROR')
   OR (status = 'PASS' AND published_at IS NULL)
ORDER BY evaluated_at DESC
LIMIT 100;
