-- Date: 2026-12-19
-- Reason: practice VACUUM on practice table only
-- Executor: Angela
-- Result: DRY RUN preview, nothing deleted
VACUUM asx_dev.silver.practice_bars RETAIN 168 HOURS DRY RUN;
