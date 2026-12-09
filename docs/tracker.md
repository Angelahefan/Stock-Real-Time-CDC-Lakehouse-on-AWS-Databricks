# ASX Pipeline Tracker

Live checklist for the ASX 200 real-time index pipeline
(`Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`).
The interactive version lives in Muse as the "ASX Pipeline Tracker" space;
this file is the repo snapshot — update it when a phase lands.

Source: Yahoo Finance `^AXJO`, 5-minute bars, polled every 5 minutes during
ASX hours 10:00–16:00 Sydney time (plus 30-minute post-close grace to 16:30).
Kafka topic `asx_index_5m`, exactly 1 partition, key `symbol|bar_ts`.
Broker: Aiven for Apache Kafka (free tier), SASL_SSL/PLAIN.
Catalog: `asx_dev` (schemas bronze/silver/gold/ops), S3 `s3://databricks-stock-stream/asx_dev/`.

## Phase 1 — Foundation (done)

- [x] Skeleton built (49 files: src, notebooks, tests, config, setup SQL, DAB)
- [x] Local tests green: pytest 14 passed, 3 skipped; ruff clean
- [x] Setup SQL run for catalog `asx_dev` (bronze/silver/gold/ops, checkpoints volume)
- [x] Pushed to GitHub main (48 of 49 files)
- [x] `.github/workflows/ci-cd.yml` added 2026-12-09 (created via GitHub web UI — the GitHub App cannot push workflow files; commit `c6685d6`, content verified identical to the local copy)

## Phase 2 — Ingestion (done)

- [x] `intraday_index_ingest.py` rewritten with confluent-kafka (localhost:9092)
- [x] Dry-run fetched real `^AXJO` bars from Yahoo
- [x] I6 live local Kafka publish/consume round-trip passed (2 fixture bars)
- [x] SASL_SSL support added (env vars only, no credentials in code); pushed 2026-12-09
- [x] Aiven service created; topic `asx_index_5m` with 1 partition confirmed
- [x] Live producer run 2026-12-09: published 41 real bars to Aiven, acked=41, failed=0
- [x] Verified by consuming the topic back: 3 bars read, values correct (volume 0 — Yahoo reports 0 for an index)
- [ ] Schedule the producer to run every 5 minutes during ASX hours (Ops follow-up)

## Phase 3 — Transformation (code done, Databricks run pending)

- [x] Parse/validate, late-arrival routing (30 min / 24 h), Last Arrival Wins dedup
- [x] Silver `foreachBatch` MERGE, Gold fact/daily/MA5/MA20 via CDF cursors
- [x] Local tests green: 124 passed, 2 skipped; ruff clean (latest run 2026-12-09)
- [x] Bronze Databricks fixes pushed 2026-12-09: repo-root import for Git-folder runs, available_now default (jobs pin continuous), shaded JAAS login module, Aiven CA PEM truststore (commits `1622e4e`–`9d08309`)
- [x] Audit fixes 2026-12-09 (H2, H3): Gold fact CDF changes deduped by (symbol, bar_ts) keeping the latest postimage by _commit_version (a double correction in one window no longer stalls the fact consumer); silver_events passes batch_id to merge_silver so per-batch dq_results history is kept, and the merge_silver docstring's non-existent offset-range fallback is corrected
- [ ] Run Bronze → Silver → Gold on Databricks (Bronze verified 2026-12-09: Run All succeeded, `SELECT COUNT(*)` = 0 as expected after close; Silver/Gold runs pending)
- [ ] Confirm the 30-minute source-lag allowance with Angela (post-close grace 30 min is approved; source-lag allowance is separate)

## Phase 4 — Data quality (code done, Databricks run pending)

- [x] Full DQ rule engine in `src/asx_index/dq.py` (DQ2): `Rule(name, condition, action)` with quarantine/warn/fail actions, `DataQualityError`, per-record evaluation returning valid/warned/quarantined/failed sets plus deterministic metrics; hard validation (malformed JSON, missing business key, unparseable `bar_ts`) can never become a valid Silver row
- [x] Quarantine per `ops.quarantine` contract (DQ3): deterministic `quarantine_id`, raw Kafka provenance, failed rules; valid records older than 24h are NOT quarantined for age — they stay in the historical-work-item flow
- [x] `ops.dq_results` writer with deterministic evaluation ids (DQ4), integrated into the shared Silver path (`merge_silver`); conflicts quarantined, `fail`-action rules raise only after evidence is recorded
- [x] Dataset-level checks (DQ5): Silver/Gold uniqueness on `(symbol, bar_ts)`, daily uniqueness, daily OHLC consistency, MA5/MA20 consistency including correction ranges
- [x] Version-bound Gold publication gate (DQ6): `ops/dq_gate.py` entrypoint, `ops.dq_gate_results` bound to exact Silver CDF version ranges; prepare → gate → publish; FAIL/ERROR blocks the target write, the `published_at` mark and the cursor advance; an old PASS cannot authorize a new candidate (fingerprint re-checked at publish)
- [x] Quarantine review (DQ7): `ops/quarantine_review.py` revalidates through the shared parse/DQ/Silver path with audited status transitions; approved Historical Backfill reuses the same rules without age-only rejection
- [x] Tests (DQ8): 173 unit tests passed, 1 skipped (was 124 passed, 2 skipped); ruff clean; opt-in Databricks integration test `tests/integration/test_data_quality_on_databricks.py` (skipped here, runs on Databricks with `ASX_DATABRICKS_DQ_INTEGRATION=1`)
- [x] Audit fix 2026-12-09 (H1): quarantine_review now passes `approved_override=` (was the non-existent `reprocess_approved=` kwarg, which crashed the review tool with TypeError on any valid row); covered by `tests/unit/test_quarantine_review.py` (178 unit tests passed after the three audit fixes)
- [ ] Run Silver → Gold with DQ on Databricks (gate rows, quarantine and `dq_results` writes still unverified on real Delta; Spark writers are written but unexecuted there)

## Phase 5 — Error handling (code done, Databricks run pending)

- [x] Error taxonomy + bounded retries (EH2): `src/asx_index/errors.py` — 15 stable error codes with retryable classification and severity, `PipelineError`/`RunLockError`/`SourceCoverageError`/`CheckpointError`/`RestoreError`, `retry_with_budget` (backoff `min(2 * 2**(attempt-1), 30) + uniform(0,1)`), `with_delta_retry` (transient Delta conflicts only, permanent failures fail fast), `sanitize_message`/`sanitize_metadata` (redacts `dapi…` tokens, passwords, URL credentials, env secret values); `ops.pipeline_runs` (ADR-005 §6.8) with idempotent MERGE by `(run_id, attempt_id)` and `safe_log_run` that never masks the original exception; retry budgets configurable via `config/asx_index.json` (`yahoo_max_attempts: 3`, `delta_max_attempts: 5`)
- [x] Restart safety (EH3): deterministic ids, idempotent Silver MERGE, work-item MERGE is insert-only (`WHEN NOT MATCHED THEN INSERT *`), valid >24h bars create a work item, never quarantine for age; no `.withWatermark()` in any notebook (guarded by a unit test)
- [x] Historical Backfill (EH4): `ops/backfill_replay.py` — `--source bronze|kafka|yahoo`, `--symbol ^AXJO`, `--start/--end` UTC, `--dry-run` default (prints the plan, writes nothing), `--execute` needs an incident id, run lock, source-coverage check; reuses Phase 3 parse/DQ/Silver MERGE with `approved_override` (overrides age routing only, never validation/precedence/gates); recomputes Gold fact + affected Sydney days + MA5/MA20 with a per-consumer version-bound gate PASS before MERGE and cursor advance; idempotent re-execution of the same interval; unscheduled approval-controlled job `asx_historical_backfill` added to `resources/asx_index.jobs.yml` (now a `spark_python_task` on `ops/backfill_replay.py`, default `--dry-run`)
- [x] Audit fix (M3, part of EH4): producer `--replay` now marks re-published bars `ingestion_mode: "replay"` in the Kafka payload (normal bars unchanged — missing marker means normal); Silver `dedup_candidates` drops an unapproved replay when a normal candidate exists for the same key, and `resolve_against_accepted` returns STALE for replay-mode records without an approved override even with a larger offset; an approved Yahoo override supersedes offset precedence only for the approved selected keys, with operator/incident/source in the run record and a stable replay id. The before/after values in the run record and the dry-run conflict preview were added by the 2026-12-09 Phase 5 audit fix (H1) below — the earlier wording overclaimed them before they existed.
- [x] Audit fixes 2026-12-09 (Phase 5 audit H1, M1, M2 — local only, not pushed yet): H1 — `approved_override` now bypasses age routing ONLY; offset-guard bypass is reserved for Yahoo-override rows (topic `"yahoo"`, offset -1) via `is_yahoo_override`; the durable `override_replay_id` column is persisted on Silver rows (`ensure_tables` adds it with `ADD COLUMN IF NOT EXISTS`, since Silver already exists on Databricks) so a later Kafka/Bronze replay cannot silently undo an approved Yahoo correction; backfill dry-run prints a conflict preview (would-change keys with before/after values) and the SUCCEEDED run row records the override's before/after summary; `build_silver_batch` extracted as the single shared parse/DQ/classify path for `merge_silver` and the preview. M1 — explicit `StructType` schemas (with types, not names) passed to `createDataFrame` in all nine writers (`write_pipeline_run`, `write_gate_result`, `write_quarantine_rows`, `write_dq_results`, `_merge_winners`, `_merge_work_items`, `_merge_daily_rows`, `_merge_ma_rows`, `_merge_fact_snapshot`), so all-None optional columns (index volume, warm-up MA5/MA20, `published_at`, `reprocessed_at`) cannot infer NullType; covered by `tests/unit/test_writer_schemas.py`. M2 — 15 FakeSpark `main()` tests for `ops/backfill_replay.py`, `ops/checkpoint_recovery.py`, `ops/rollback_restore.py` in `tests/unit/test_ops_entrypoints.py` (dry-run prints plan + preview and writes nothing; `--execute` without incident id exits 2; execute path with fake source/merge/gold; checkpoint dry-run rejects an existing new path; restore analysis-only writes nothing). 264 unit tests passed, 1 skipped (was 230); ruff clean.
- [x] Checkpoint recovery (EH5): `ops/checkpoint_recovery.py` — inspect/dry-run by default, approval guard, new isolated checkpoint path required (never deletes/overwrites a checkpoint automatically), validates Kafka offsets / Bronze Delta version boundaries and retained history; the tool never starts a stream
- [x] CDF / partial Gold-write recovery (EH6): `recover_gold_consumer` re-reads the affected consumer's uncommitted CDF range and idempotently recomputes that consumer's target; a crash between the target write and the cursor update is recovered by replaying the same range; DQ gate failure and CDF retention gap (`CDF_GAP`) never advance the cursor; a corrected historical bar updates fact, the affected Sydney day and up to 19 following MA20 rows (shared MA recomputation, ADR-004)
- [x] Reviewed Delta restore (EH7): `ops/rollback_restore.py` — read-only history and impact analysis by default; requires table/version, writers paused and explicit approval before any `RESTORE`; only medallion tables may be restored, never Ops tables; reconciles downstream CDF and Gold outputs afterwards and records the rollback-of-rollback plan (restore to the pre-restore version)
- [x] Tests (EH8): 264 unit tests passed, 1 skipped (was 230 passed, 1 skipped; +34 from the 2026-12-09 Phase 5 audit fixes H1/M1/M2 — 9 H1, 10 M1, 15 M2); ruff clean; new `tests/unit/test_error_handling.py` and `tests/unit/test_recovery.py`, extended `tests/unit/test_late_arrivals.py` (replay-marker cases — closes the Phase 3 open item noted there), opt-in Databricks integration test `tests/integration/test_recovery_on_databricks.py` (skipped here, runs on Databricks with `ASX_DATABRICKS_RECOVERY_INTEGRATION=1`)
- [ ] Run backfill / checkpoint / restore / CDF recovery on Databricks (real Delta, CDF retention and checkpoint behaviour still unverified there; local tests use a fake Spark session)

## Phase 6 — Monitoring (not started)

- [ ] Freshness / integrity / reconciliation checks and alerts
- [ ] Databricks system-table dashboards (billing, audit, job timeline, query history)

## Phase 7 — Deployment (not started)

- [ ] `databricks bundle validate -t dev` (blocked: no CLI/workspace access from here)
- [ ] CI/CD via GitHub Actions (workflow in repo, commit `c6685d6`; first 3 runs on main all green 2026-12-09, ~1m15s each; first run showed 1 warning annotation, run itself successful)
- [ ] End-to-end live trace: Yahoo → Aiven → Bronze → Silver → Gold on Databricks

## Follow-ups

- [x] Aiven password rotated 2026-12-09 (old password was pasted in chat; new password is in the Databricks secret, never in chat or code)
- [x] Databricks secret scope `asx-kafka`, key `sasl-password` — stored 2026-12-09; Bronze Run All verified the same evening (count 0, expected after close)
- [ ] Producer scheduling (every 5 min, ASX hours)
