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
- [x] Schedule the producer to run every 5 minutes during ASX hours (Ops follow-up) — GitHub Actions (free, public repo) chosen 2026-12-10; proposal in `docs/producer-schedule-workflow-proposal.md`; 4 secrets added 2026-12-10 (`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_PEM`); workflow file `.github/workflows/asx-producer.yml` added via web UI 2026-12-10 (commit `221fa20`, content verified to match the proposal exactly); first live verification needs market hours (from 10:00 next trading day)

## Phase 3 — Transformation (code done, Databricks run pending)

- [x] Parse/validate, late-arrival routing (30 min / 24 h), Last Arrival Wins dedup
- [x] Silver `foreachBatch` MERGE, Gold fact/daily/MA5/MA20 via CDF cursors
- [x] Local tests green: 124 passed, 2 skipped; ruff clean (latest run 2026-12-09)
- [x] Bronze Databricks fixes pushed 2026-12-09: repo-root import for Git-folder runs, available_now default (jobs pin continuous), shaded JAAS login module, Aiven CA PEM truststore (commits `1622e4e`–`9d08309`)
- [x] Hotfix 2026-12-10: `ensure_tables` used `ALTER TABLE ... ADD COLUMN IF NOT EXISTS override_replay_id` — the Databricks Spark parser rejects it (`[PARSE_SYNTAX_ERROR]` at 'EXISTS') on the first live Bronze run after the Phase 5 audit fix; now checks the schema with DESCRIBE first and issues a plain ADD COLUMN only when the column is missing (3 new tests; 370 passed, 1 skipped locally)
- [x] Hotfix 2026-12-10: Silver failed live with `TypeError: 'Column' object is not callable` — on Serverless (Spark Connect) `merge_silver` derived the session from `batch_df.sql_ctx.sparkSession`, but a Connect DataFrame has no `sql_ctx` and attribute access silently returns a Column; `merge_silver` now takes an explicit `spark=` (notebook passes its session) and keeps the old derivation only as a fallback (2 new tests; 372 passed, 1 skipped locally). Lesson recorded: after Pulling new code in Databricks, start a new session before re-running a notebook that imports repo .py files (the old module stays cached otherwise).
- [x] Hotfix 2026-12-10: Silver then failed live with `DATATYPE_MISMATCH` in `_read_silver_accepted` — the row-value `IN ((symbol, UNIX_TIMESTAMP(bar_ts)) IN (('^AXJO', ...), ...))` is rejected because the two sides' structs have different field names; the lookup now compares scalars grouped by symbol (`symbol = '...' AND UNIX_TIMESTAMP(bar_ts) IN (...)`, epochs deduped). Local fakes never parsed the SQL, so this only surfaced on real Spark (2 new tests; 374 passed, 1 skipped locally).
- [x] Deploy setup 2026-12-10: CLI v1.30.0 installed; Angela's local clone was behind GitHub, pulled. `databricks auth describe` failed with `parse "https://${workspace.host}"` — root cause was a bug in `databricks.yml`: `targets.dev.workspace.host` was the literal template placeholder `${workspace.host}` (not a real bundle variable), and the CLI took it literally as the host, overriding the profile. Fixed to the real host `https://dbc-8905f1f8-8da3.cloud.databricks.com` (only occurrence; the `${workspace.current_user.userName}` in `root_path` is a real bundle variable and stays). Login then succeeded twice, so two profiles exist (DEFAULT + dbc-8905f1f8-8da3, same workspace 7474656211082069); use DEFAULT. `bundle validate -t dev` then failed twice: first `notebook "resources/notebooks/silver_events" not found` — the jobs YAML's four `notebook_path` values lacked the `.py` extension the bundle requires for local files; fixed. Then `notebook resources/notebooks/bronze_kafka_stream.py not found` — the real cause: paths in `resources/asx_index.jobs.yml` resolve relative to `resources/`, so all 9 file references (4 notebook_path + 5 python_file) needed a `../` prefix; fixed, and the deployment tests now resolve paths relative to `resources/` (the old test resolved from the repo root, which is why it missed this). **`bundle validate -t dev` passed 2026-12-10 15:43 AEDT.** `bundle deploy -t dev` then failed on all 7 jobs: (1) three Quartz expressions rejected — one of day-of-month / day-of-week must be `?`, so hourly `0 0 * * * *` → `0 0 * ? * *`, monitoring `0 0/5 10-15 * * MON-FRI` → `0 0/5 10-15 ? * MON-FRI`, EOD `0 0 17 * * MON-FRI` → `0 0 17 ? * MON-FRI`; (2) four jobs rejected with "Only serverless compute is supported in the workspace" — the workspace is serverless-only, so ALL job clusters were removed (notebook tasks run on serverless by omitting cluster config; Python tasks need `environment_key` + job-level `environments` v2), `resources/cluster_policy.json` is now an unused artifact, and the deployed Bronze/Silver streams became scheduled `available_now` micro-batches every 5 min during the session (`0 0/5 10-16 ? * MON-FRI`) because Serverless cannot run continuous triggers — checkpoints persist across runs, same behaviour as the verified manual runs. Architecture docs updated with the change (DEP-001 in `docs/architecture-decisions.md`, §12.3/§13.1 in `docs/architecture.md`, README runbook, phase-7 plan). 376 passed, 1 skipped, ruff clean. **`bundle deploy -t dev` succeeded 2026-12-10 15:56 AEDT** — all 7 jobs created (Resources: 7 created, 0 changed, 0 deleted, 0 unchanged). First `bundle run -t dev asx_integration_test` (job 1101375858646936, run 97688599180098) failed in 33s with `NameError: name '__file__' is not defined` at `ops/run_integration_test.py:59` — Databricks serverless `spark_python_task` runs the script via `exec()`, where `__file__` does not exist; the local tests had missed it because they import the module (import defines `__file__`). Fix: derive the ops/ dir from the `_repo_root()` cwd walk-up instead of `__file__`, plus a regression test that execs the file with no `__file__` in the namespace, the way the runtime does. Pushed (commits ebc0750, 4e375d0, 7325393), verified identical by fresh clone. Second run 2026-12-10 17:25 AEDT failed with `SystemExit: 0` — that means `main()` had returned 0 (all 8 checks passed) but the Databricks exec runner treats ANY raised SystemExit as a task failure. Same bare `raise SystemExit(main())` pattern was in all 9 ops entrypoints, so the monitoring/EOD/backfill jobs would have failed the same way (today's 17:00 EOD run included). Fix: shared `exit_with_code(code, is_script)` helper in `src/asx_index/ops.py` — raises SystemExit only when run as a real script (`__file__` defined), returns normally on success under exec(), raises RuntimeError on failure under exec() — wired into all 9 `__main__` blocks, plus 3 regression tests (script mode, exec mode, no bare SystemExit left in ops/). 380 passed, 1 skipped, ruff clean. (The local producer `src/ingestion/intraday_index_ingest.py` keeps its `raise SystemExit(main())` — it runs as a normal local script, where that works.) Third run 2026-12-10 ~18:00 AEDT: **`integration test SUCCEEDED: 8/8 checks passed`** (confirmed by Angela) — deployment smoke test green.
- [x] Audit fixes 2026-12-09 (H2, H3): Gold fact CDF changes deduped by (symbol, bar_ts) keeping the latest postimage by _commit_version (a double correction in one window no longer stalls the fact consumer); silver_events passes batch_id to merge_silver so per-batch dq_results history is kept, and the merge_silver docstring's non-existent offset-range fallback is corrected
- [ ] Run Bronze → Silver → Gold on Databricks (Bronze verified 2026-12-09: Run All succeeded, `SELECT COUNT(*)` = 0 as expected after close; Silver/Gold runs pending)
- [x] 30-minute source-lag allowance confirmed with Angela 2026-12-10: keep 30 minutes (post-close grace 30 min was already approved; the allowance is separate — it nets out Yahoo's ~20-min publication lag before classifying a bar normal/late)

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

## Phase 6 — Monitoring (code done, Databricks run pending)

- [x] Ops contracts (M1): Phase 6 owns `ops.freshness_results`, `ops.integrity_results`, `ops.reconciliation_results`, `ops.alerts` (ADR-005 §6.9–6.12), plus `ops.monitoring_metrics` for the persisted lateness/backlog aggregation (Phase 6 audit M1); `ops.pipeline_runs` stays Phase 5-owned and is only written to. ASX calendar in `src/asx_index/monitoring.py` covers 2026–2027 (verified against the official ASX trading calendar: full-day closures and 14:10 early closes on 2026-12-24 / 2026-12-31 and 2027-12-24 / 2027-12-31; ANZAC Day 2026-04-25 falls on a Saturday, no weekday closure; 2027 corrections applied 2026-12-09 — Australia Day 2027-01-26 and Boxing Day substitute 2027-12-28 closed, ANZAC observed 2027-04-26 open) — verified against the official ASX trading calendar 2026-12-10 (no discrepancies; ANZAC Day 2027-04-26 confirmed OPEN); Angela waived further verification (practice project); dates beyond the calendar are `unverified` and report NOT_APPLICABLE, never a false GAP
- [x] Run logging (M2): `run_duration_ms` helper plus `safe_log_run` (a logging failure never masks the original error); run rows carry run/attempt ids, duration in details, row counts, error code/message, replay/incident references; statuses distinguish SUCCEEDED / FAILED / STARTED / RETRYING / SKIPPED / RECOVERY
- [x] Freshness (M3): `ops/freshness_checks.py` reads Silver 5-minute and Gold-fact 120-minute targets from `config/data_slas.json`; Australia/Sydney with DST-safe conversion; completed-bar grace (bar due at start + 5 min + 5 min source grace); event time and ingestion time tracked separately; FRESH / STALE / NO_DATA / NOT_APPLICABLE / ERROR written idempotently to `ops.freshness_results`; out-of-session checks are NOT_APPLICABLE, never stale
- [x] Integrity (M4): `ops/pipeline_integrity_checks.py` — per-(topic, partition) offset continuity from Bronze with retention ambiguity qualified separately (offsets below the retained bound are ambiguous, not certain loss); Silver/Gold business-key uniqueness; per-consumer CDF stall detection (caught-up cursor is PASS, no false alarm during no-input periods; cursor ahead is ERROR; bootstrap is NOT_APPLICABLE); Gold correction completeness for recently COMPLETED work items (fact update, affected Sydney-day aggregate, corrected bar plus up to 19 following MA20 rows, recomputed with the shared Phase 3 functions); passing AND failing results persisted to `ops.integrity_results`
- [x] EOD reconciliation (M5): `ops/recon_eod.py` — expected slots from the calendar (72 full day, 50 early close); compares distinct Silver `bar_ts`; inspects open historical work items before requesting replay; calls the Phase 5 bounded backfill (dry-run first, execute only with `--execute` + `--incident-id`); re-runs reconciliation after replay and Gold updates; BACKFILLED only after verified Silver/Gold recheck, otherwise GAP or ERROR; max lookback 5 days; results in `ops.reconciliation_results`
- [x] Lateness / backlog / alerts (M6): `src/asx_index/monitoring.py` aggregates arrival classes in distinct business keys (never retries), delay percentiles p50/p95/p99 with sample counts, corrections/duplicates, work-item backlog (open count, oldest pending age, replay outcomes, unrecoverable gaps), Gold correction lag; the 13-type alert catalog from plan §9 in `ops.alerts` with 24-hour dedup per alert type/entity (occurrence count increments, `first_seen_at` kept); no alert auto-executes a backfill or bypasses operator approval; valid late data is counted operationally, never as a DQ failure
- [x] SQL + jobs (M7): `sql/monitoring.sql` extended with read-only queries (runs, freshness, offsets, DQ, late distributions, backlog, EOD, corrections, alerts, `fully_published_version`, MA warm-up NULLs, daily `volume_data_complete`); `resources/asx_index.jobs.yml` adds dev-only schedules — `asx_monitoring` every 5 minutes 10:00–15:55 Mon–Fri Australia/Sydney (narrowed from 10-16 by the Phase 6 audit L6 fix), `asx_eod_reconciliation` 17:00 Mon–Fri Australia/Sydney — both `max_concurrent_runs: 1`; the monitoring jobs run the three argparse CLIs as `spark_python_task` (Phase 6 audit M4 partial); the audit M2 bundle issue (no compute, absolute notebook paths) is still open and belongs to Phase 7, not fixed here
- [x] Tests (M8): 332 unit tests passed, 1 skipped (was 264 passed, 1 skipped; +68 — calendar/freshness/offsets/CDF/correction/metrics/alerts in `tests/unit/test_monitoring.py`, entrypoint tests in `tests/unit/test_integrity.py` and `tests/unit/test_recon_eod.py`, late-data counting in `tests/unit/test_late_arrivals.py`); ruff clean; opt-in Databricks integration test `tests/integration/test_monitoring_on_databricks.py` (skipped here, runs on Databricks with `ASX_DATABRICKS_MONITORING_INTEGRATION=1`)
- [x] Phase 6 audit-style fixes found while testing (local only, not pushed yet): `raise_alert`/`set_alert_status` in `src/asx_index/ops.py` queried `{catalog}.alerts` instead of `{catalog}.ops.alerts` (dedup would have read a non-existent table) — fixed to `ops.alerts`; the uniqueness check in `ops/pipeline_integrity_checks.py` applied `check_unique_keys` to GROUP BY results and could never fail — fixed to count the duplicated keys; `recover_gold_consumer` is imported from `asx_index.recovery`, not `asx_index.tables`; a ruff SIM114 auto-fix in `check_gold_correction_complete` would have made within-tolerance daily values fail exact equality — reverted to the nested form and pinned by a regression test
- [x] Phase 6 audit fixes 2026-12-09 (HIGH + MEDIUM + small LOWs, local only, not pushed yet; 348 unit tests passed, 1 skipped — was 332; ruff clean; new `tests/unit/test_phase6_audit_fixes.py`, 16 tests, with a naive-datetime FakeSpark): H1 — `as_utc_aware()` in `src/asx_index/monitoring.py` normalises naive Spark `collect()` datetimes to aware UTC at the read boundary (`ops/freshness_checks.py` Silver/Gold readers, `ops/recon_eod.py` Silver bars / work items / Gold coverage, `ops/pipeline_integrity_checks.py` CDF progress / completed work items / correction evidence, `raise_alert` dedup `last_seen_at`, `backlog_summary` `detected_at`) and defensively inside `evaluate_freshness`, `detect_cdf_stall`, `reconcile_session`, `check_gold_correction_complete` — same pattern Phase 3 already used in `merge_silver`/`_read_silver_accepted`. M1 — new `ops/monitoring_aggregation.py` step (reads work items + Silver provenance, persists lateness/backlog metrics to new `ops.monitoring_metrics` via `write_monitoring_metric`/`MONITORING_METRIC_SCHEMA`, returns backlog / recent DQ-gate FAIL/ERROR / open `correction_precedence` conflicts) wired into `run_freshness_checks` and `run_integrity_checks`, which now evaluate alerts once through `evaluate_alerts` (new `pipeline_failures` input → PIPELINE_FAILED); `ops/recon_eod.py` routes its EOD / backfill / source-unavailable / pipeline-failure alerts through `evaluate_alerts` too. A test asserts all 13 catalog alert types are reachable from an entrypoint. M2 — 2027 ASX calendar corrected against asx.com.au: added Australia Day 2027-01-26 (Tue, CLOSED) and Boxing Day substitute 2027-12-28 (Tue, CLOSED), removed ANZAC Day observed 2027-04-26 (Mon, ASX OPEN), and relabelled 2027-12-27 as Christmas Day (observed); 2026 calendar unchanged. M3 — correction completeness now skips the MA leg for corrections completed less than the 60-minute hourly MA publication window ago (`MA_PUBLICATION_WINDOW_MINUTES`, `--ma-window-minutes`), and `asx_gold_batch` gains the `gold_streaming_aggregates` (gold_ma) notebook task in `resources/asx_index.jobs.yml` — this also closes the MA half of the carried-over Phase 1–4 audit M1 (the integration-test job still points at a pytest file). M4 (partial) — `asx_monitoring` and `asx_eod_reconciliation` changed from `notebook_task` to `spark_python_task` for the three argparse CLIs, matching the Phase 5 backfill job; compute/paths/bundle-validate still belong to Phase 7. L3 — `raise_alert`/`set_alert_status` SQL-escape `dedup_key`/`alert_id` (`_sql_literal`). L6 — `asx_monitoring` cron narrowed 10-16 → 10-15 (last run 15:55; drops the 11 post-close NOT_APPLICABLE runs/day). L8 — a future `--date` is rejected (exit 2 in `main`; `ValueError` in `run_reconciliation` for a future trading day; a future holiday is still NOT_APPLICABLE). L9 — `pipeline_integrity_checks.main` returns exit 2 for a bad `--partitions` value instead of an uncaught ValueError. Test-fake fix in `tests/unit/test_integrity.py`: the alerts dedup SELECT is now answered before the table-data branches (a dedup key naming a Gold table was misrouted to a data row; the old code swallowed the resulting KeyError inside the per-check try/except).
- [ ] Phase 6 audit open items (not fixed in this pass): L1, L2, L4, L5, L7, L10, L11; Phase 5 audit M3–M6 and L1–L12 (the 30-minute source-lag allowance was confirmed by Angela 2026-12-10). The carried-over Phase 1–4 audit M1 remainder (integration-test job pointed at a pytest file) and M2 (jobs yml compute/absolute notebook paths) are closed by Phase 7 (DEP2/DEP3); only `databricks bundle validate -t dev` itself remains unrun (no CLI/workspace access).
- [ ] Run monitoring / integrity / EOD jobs on Databricks (schedules, real Delta CDF behaviour, checkpoint resume and live freshness still unverified there; local tests use a fake Spark session)
- [ ] Databricks system-table dashboards (billing, audit, job timeline, query history)

## Phase 7 — Deployment (code done, workspace steps pending)

DEP1 inventory (2026-12-09): Phase 1–6 code, configs, DAB files,
jobs, tests and Ops contracts inspected. Blockers: no Databricks
CLI / workspace access from this VM (`databricks bundle validate`,
`bundle deploy`, integration jobs all blocked); the GitHub App
cannot push `.github/workflows/*` (403); GitHub secrets for
Databricks can only be added by Angela; the integration job pointed
at a pytest file (false pass — fixed in DEP3 below); jobs had no
compute and absolute notebook paths (fixed in DEP2 below).

- [x] DEP2 bundle: `databricks.yml` is dev-only (`dev` is the only
  target) with an explicit stable root
  (`/Workspace/Users/<you>/.bundle/asx_index/dev`);
  `resources/asx_index.jobs.yml` gives every task an explicit job
  cluster (`asx_stream_cluster` / `asx_batch_cluster`, mirroring
  `resources/cluster_policy.json`: Spark 16.4.x-scala2.12,
  i3.xlarge, autoscale 1–2, Photon parquet writer) and
  bundle-relative notebook/python paths — this closes the
  carried-over Phase 1–4 audit M2 and the Phase 6 audit M4
  remainder. Serverless is NOT used for the deployed streams:
  continuous triggers are unsupported there (observed 2026-12-09).
  The cluster-policy JSON is still an artifact only; the policy
  must be created in the workspace and its policy ID added before
  first deploy (README runbook Step 0). Dependencies pinned in
  `requirements.txt` / `requirements-dev.txt` (yfinance 1.8.0,
  confluent-kafka 2.16.2, pytest 9.2.0, ruff 0.17.6, pyspark 4.3.0,
  pyyaml 6.0.4 — the last added because the deployment tests import
  it; `delta-spark` stays unpinned, it is not installed locally and
  no tested version exists to pin). No prod/staging target, no
  tag-based deploy, no backfill schedule.
- [x] DEP3 jobs: Bronze/Silver stream independently with distinct
  checkpoints (`mode: continuous` pinned in the deployed jobs;
  ad-hoc runs default to `available_now`); Gold runs hourly
  (quartz `0 0 * * * *`, Australia/Sydney) with serialized
  fact/daily → MA consumers and independent CDF cursors
  (`max_concurrent_runs: 1`); monitoring/EOD keep their
  Sydney/DST-aware schedules; backfill stays unscheduled with a
  dry-run default and `max_concurrent_runs: 1` (which serialises
  only that job — the operator pause in the runbook still applies).
  The integration job is redefined to run the real
  `ops/run_integration_test.py` smoke test (imports, 30m/24h
  config, routing boundaries, DQ separation, backfill
  authorisation, scratch-table write/read/drop in an isolated
  `integration_test` schema, 11 Ops tables present, AST-based
  no-watermark guard; exactly one `ops.pipeline_runs` row for
  itself; never touches business tables, checkpoints or Kafka) —
  this closes the remaining half of the carried-over Phase 1–4
  audit M1.
- [x] DEP5 PR CI regression tests: `tests/unit/test_deployment.py`
  (19 tests — bundle YAML contracts, AST watermark guard,
  entrypoint behaviour with a fake Spark); the pre-existing
  watermark guard in `tests/unit/test_recovery.py` was a false
  pass (it globbed `tests/notebooks/`, which does not exist) and
  is fixed to scan the real `notebooks/` tree with the same AST
  check. The workflow change itself is a proposal in
  `docs/ci-cd-workflow-proposal.md` (ruff scope expanded to
  `src tests notebooks ops`, safe guarded `bundle validate`, trusted
  `main` deploy job in the protected `dev` environment, integration
  job run with terminal wait, tags never deploy) — NOT applied,
  because the GitHub App cannot push workflow files.
- [x] DEP4 manual dev deployment: `databricks bundle validate -t dev` passed 2026-12-10 15:43 AEDT; `databricks bundle deploy -t dev` succeeded 2026-12-10 15:56 AEDT — all 7 jobs created. See README runbook Steps 0–2.
- [x] DEP6 trusted main-branch deploy: done 2026-12-10 evening — secrets `DATABRICKS_HOST` / `DATABRICKS_TOKEN` added, protected environment `dev` created (required reviewer Angela, branches main only), workflow applied via GitHub web UI; fixes needed on the way: GitHub rejects `secrets` in step `if` (run #146), `databricks/setup-cli` has no v0/v1 tags (runs #147/#149), pinned `@v1.24.0`, first token lacked workspace scope (run #151 validate 403) replaced with unrestricted token `github-ci-v2`; run #151 attempt 2 check SUCCEEDED, Angela approved the deploy, CI deploy SUCCEEDED (81 files uploaded, 1 deleted, 7 jobs unchanged) and the CI integration test SUCCEEDED 8/8. See README runbook Step 3 and `docs/ci-cd-workflow-proposal.md`.
- [x] DEP6 integration job: `databricks bundle run -t dev
  asx_integration_test` — after two runtime fixes (`__file__`, then
  `SystemExit: 0`), third run 2026-12-10 17:36 AEDT:
  **integration test SUCCEEDED: 8/8 checks passed**. See README
  runbook Step 4.
- [x] Jobs UI verification 2026-12-10 20:54 AEDT (read-only): all 7 jobs bundle-managed; Bronze/Silver runs 16:00–16:55 all SUCCEEDED; Gold 5 hourly runs 16:00–20:00 SUCCEEDED; monitoring no runs (schedule ends 15:59, deploy 15:56 — first runs 2026-12-11 10:00); EOD 17:00 FAILED `SystemExit: 1` — ran on pre-fix code with Silver at 42/72 bars, so GAP by design (not a code crash); integration test 17:36 run SUCCEEDED 8/8 confirmed in run output.
- [ ] DEP7 approval/rollback/drift rehearsal: unapproved backfill
  execute rejected (exit 2), dry-run writes nothing, tag does not
  deploy, known-good redeploy, drift reconciliation (blocked:
  needs workspace). See README runbook Steps 5–6.
- [ ] DEP8 end-to-end release rehearsal: Kafka → Bronze → Silver →
  Gold, late correction, >24h historical routing, approved isolated
  backfill, corrected daily/MA, monitoring/EOD without auto-backfill
  (blocked: needs market hours + workspace). See README runbook
  Step 7.
- [x] `databricks bundle validate -t dev` passing (passed 2026-12-10 15:43 AEDT)
- [x] CI/CD via GitHub Actions: Phase 7 workflow applied 2026-12-10 (replacing the `c6685d6` stub); run #151 attempt 2 Success — check green (ruff/pytest/validate) and deploy approved + succeeded with integration test 8/8
- [x] End-to-end live trace: Yahoo → Aiven → Bronze → Silver → Gold on Databricks, verified manually 2026-12-10 (Bronze 82, Silver 42, Gold fact 42 / daily 1 / MA 42)

## Follow-ups

- [x] Aiven password rotated 2026-12-09 (old password was pasted in chat; new password is in the Databricks secret, never in chat or code)
- [x] Databricks secret scope `asx-kafka`, key `sasl-password` — stored 2026-12-09; Bronze Run All verified the same evening (count 0, expected after close)
- [x] Producer scheduling (every 5 min, ASX hours) — 4 GitHub secrets added 2026-12-10; workflow file `.github/workflows/asx-producer.yml` added via web UI 2026-12-10 (commit `221fa20`); first live run verification needs market hours (from 10:00 next trading day)
