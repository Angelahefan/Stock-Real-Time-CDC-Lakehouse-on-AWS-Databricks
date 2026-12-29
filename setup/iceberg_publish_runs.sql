-- Run log for the Iceberg Gold mirror publisher.
-- Run once in Databricks SQL before enabling the publish workflow.
CREATE TABLE IF NOT EXISTS asx_dev.ops.iceberg_publish_runs (
    run_id STRING NOT NULL,
    started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP,
    status STRING NOT NULL,
    window_start DATE,
    window_end DATE,
    rows_published BIGINT,
    snapshot_id BIGINT,
    error_message STRING
) USING DELTA;
