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

-- Phase 6: recent pipeline runs with duration (M2). Duration is
-- derivable from started_at/ended_at; the ADR pipeline_runs table
-- has no duration column.
SELECT run_id, attempt_id, pipeline, task, status,
       started_at, ended_at,
       (UNIX_TIMESTAMP(ended_at) - UNIX_TIMESTAMP(started_at)) * 1000
         AS duration_ms,
       rows_in, rows_out, rows_rejected, error_code, error_message
FROM asx_dev.ops.pipeline_runs
WHERE started_at > current_timestamp() - INTERVAL 24 HOURS
ORDER BY started_at DESC
LIMIT 100;

-- Phase 6: latest freshness outcome per dataset (M3). Event-time lag
-- and ingestion lag are different concepts; both are shown.
SELECT dataset, status, lag_minutes, sla_minutes,
       last_event_ts, last_ingested_at, checked_at
FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY dataset ORDER BY checked_at DESC) AS rn
  FROM asx_dev.ops.freshness_results
) ranked
WHERE rn = 1;

-- Phase 6: Kafka offset anomalies and duplicate business keys (M4).
SELECT check_id, dataset, topic, partition, expected_offsets,
       observed_offsets, missing_offsets, duplicate_business_keys,
       checked_at, status, details
FROM asx_dev.ops.integrity_results
WHERE status IN ('FAIL', 'ERROR')
ORDER BY checked_at DESC
LIMIT 100;

-- Phase 6: per-consumer CDF cursors and fully-published readiness
-- (M4/M7). fully_published_version is the minimum committed version
-- only when all three consumers are initialized and gated;
-- otherwise NOT_READY (a readiness metric, not atomicity).
SELECT consumer_name, last_committed_version, updated_at, run_id, status
FROM asx_dev.ops.watermarks
ORDER BY consumer_name;

-- Phase 6: fully-published version (NULL = NOT_READY: a consumer is
-- missing or never committed).
SELECT MIN(last_committed_version) AS fully_published_version,
       COUNT(*) AS consumers_reporting
FROM asx_dev.ops.watermarks
WHERE consumer_name IN ('gold_fact', 'gold_daily', 'gold_ma')
  AND status = 'COMMITTED'
HAVING COUNT(*) = 3;

-- Phase 6: DQ failures and quarantine counts, excluding valid
-- historical work items from DQ failure totals (M6). Work items live
-- in ops.historical_work_items, a separate table — they are never
-- counted here; only genuine rule failures appear.
SELECT dataset, rule_name, SUM(failed_rows) AS failed_rows,
       SUM(rejected_rows) AS rejected_rows
FROM asx_dev.ops.dq_results
WHERE status = 'FAIL'
GROUP BY dataset, rule_name
ORDER BY failed_rows DESC;

-- Phase 6: arrival classification from Silver provenance (M6).
-- Source delay = Kafka record timestamp minus bar start; the
-- 30-minute / 24-hour classification itself is Phase 3's, computed
-- in code — this query only observes it. Counts are distinct
-- business keys, never retries or identical replays.
SELECT
  CASE
    WHEN (UNIX_TIMESTAMP(kafka_timestamp) - UNIX_TIMESTAMP(bar_ts)) / 60
           - 30 <= 30 THEN 'normal'
    WHEN (UNIX_TIMESTAMP(kafka_timestamp) - UNIX_TIMESTAMP(bar_ts)) / 60
           - 30 <= 1440 THEN 'late_auto'
    ELSE 'historical_pending'
  END AS arrival_class,
  COUNT(DISTINCT CONCAT(symbol, '|', CAST(bar_ts AS STRING)))
    AS distinct_keys,
  PERCENTILE_APPROX(
    (UNIX_TIMESTAMP(kafka_timestamp) - UNIX_TIMESTAMP(bar_ts)) / 60,
    ARRAY(0.5, 0.95, 0.99)) AS delay_minutes_p50_p95_p99
FROM asx_dev.silver.asx_index_5m
WHERE kafka_timestamp IS NOT NULL
GROUP BY arrival_class;

-- Phase 6: historical backlog by status, oldest pending item (M6).
SELECT status, COUNT(*) AS items,
       MIN(detected_at) AS oldest_detected_at
FROM asx_dev.ops.historical_work_items
GROUP BY status
ORDER BY items DESC;

-- Phase 6: EOD reconciliation by Sydney trading date (M5), latest
-- attempt per date.
SELECT trading_date_sydney, session_type, expected_count,
       actual_distinct_count, status, replay_run_id, checked_at
FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY trading_date_sydney ORDER BY checked_at DESC) AS rn
  FROM asx_dev.ops.reconciliation_results
) ranked
WHERE rn = 1
ORDER BY trading_date_sydney DESC
LIMIT 30;

-- Phase 6: accepted corrections and their override audit (M6).
-- Rows written by an approved Yahoo override carry a replay id;
-- ordinary rows do not.
SELECT symbol, bar_ts, close, offset, override_replay_id, ingested_at
FROM asx_dev.silver.asx_index_5m
WHERE override_replay_id IS NOT NULL
ORDER BY bar_ts DESC
LIMIT 100;

-- Phase 6: MA warm-up NULLs and daily volume completeness (M7).
-- MA5/MA20 are NULL before 5/20 observed bars — expected, not a
-- failure. Daily volume is NULL whenever any contributing bar
-- volume is NULL (volume_data_complete = false).
SELECT bar_ts, ma5, ma20
FROM asx_dev.gold.agg_asx_index_5m_ma
WHERE ma5 IS NULL OR ma20 IS NULL
ORDER BY bar_ts DESC
LIMIT 100;

SELECT trading_date, volume, volume_data_complete, bar_count
FROM asx_dev.gold.agg_daily_asx_index
WHERE volume_data_complete = false
ORDER BY trading_date DESC
LIMIT 100;

-- Phase 6: open / acknowledged / resolved alerts (M6).
SELECT alert_type, severity, status, COUNT(*) AS alerts,
       SUM(occurrence_count) AS occurrences,
       MIN(first_seen_at) AS first_seen
FROM asx_dev.ops.alerts
GROUP BY alert_type, severity, status
ORDER BY alerts DESC;
