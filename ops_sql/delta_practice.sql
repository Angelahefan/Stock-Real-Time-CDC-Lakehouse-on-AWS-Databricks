-- Delta practice SQL for interview prep
-- Practice table only: asx_dev.silver.practice_bars
-- Commented statements change data, create a table, or grant access:
-- uncomment and run one at a time, never Run All blindly.

-- Scenario: 1. query slow, check small files
--           2. many small files, compact and cluster by time
--           3. check again, numFiles should drop
-- Say: I check numFiles first, then OPTIMIZE with ZORDER, then verify.
DESCRIBE DETAIL asx_dev.silver.practice_bars;
OPTIMIZE asx_dev.silver.practice_bars ZORDER BY (bar_ts);
DESCRIBE DETAIL asx_dev.silver.practice_bars;

-- Scenario: 1. audit who changed the table and when, find the old version
--           2. time travel: check old data (accidental delete,
--              reconciliation, verify a backfill)
--           3. only if the old data is right: restore it, or clone it aside
-- Say: HISTORY gives me the version, VERSION AS OF checks it before I restore.
DESCRIBE HISTORY asx_dev.silver.practice_bars LIMIT 5;
SELECT count(*) FROM asx_dev.silver.practice_bars VERSION AS OF 0;
-- Replace 0 with the version you found in HISTORY above.
-- By time instead of version:
-- SELECT * FROM asx_dev.silver.practice_bars TIMESTAMP AS OF '2026-12-19 18:00:00';
-- Clone the old version aside to compare (safer than restoring straight away):
-- CREATE OR REPLACE TABLE asx_dev.silver.practice_bars_old
--   CLONE asx_dev.silver.practice_bars VERSION AS OF 0;
-- Restore the table itself to the old version:
-- RESTORE asx_dev.silver.practice_bars TO VERSION AS OF 0;

-- Scenario: 1. old files piling up, preview what can be cleaned
--           2. confirm the list, then delete for real
-- Say: VACUUM DRY RUN first; real VACUUM removes files older than retention,
--      and time travel to those versions is gone after that.
VACUUM asx_dev.silver.practice_bars RETAIN 168 HOURS DRY RUN;
-- VACUUM asx_dev.silver.practice_bars RETAIN 168 HOURS;

-- Scenario: check table properties, e.g. is Change Data Feed on
-- Say: SHOW TBLPROPERTIES tells me delta.enableChangeDataFeed and retention.
SHOW TBLPROPERTIES asx_dev.silver.practice_bars;

-- Scenario: 1. copy a table for practice without touching the real one
--           2. check the copy (row count / numFiles)
-- Say: DEEP CLONE copies data and metadata; SHALLOW CLONE only points at files.
-- CREATE TABLE asx_dev.silver.practice_bars
--   DEEP CLONE asx_dev.silver.asx_index_5m;
DESCRIBE DETAIL asx_dev.silver.practice_bars;

-- Scenario: upsert by key, update matched rows and insert new ones
-- Say: MERGE on the business key makes the load idempotent on rerun.
-- MERGE INTO target
-- USING source
--   ON target.symbol = source.symbol AND target.bar_ts = source.bar_ts
-- WHEN MATCHED THEN UPDATE SET *
-- WHEN NOT MATCHED THEN INSERT *;

-- Scenario: 1. give an analyst read access
--           2. check who has access now
-- Say: In Unity Catalog I grant SELECT on the table, then SHOW GRANTS to verify.
-- GRANT SELECT ON TABLE asx_dev.silver.practice_bars TO `analyst@example.com`;
-- SHOW GRANTS ON TABLE asx_dev.silver.practice_bars;
