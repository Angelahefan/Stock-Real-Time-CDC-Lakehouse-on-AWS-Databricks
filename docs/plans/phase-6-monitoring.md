# Phase 6 Capability Plan: Monitoring, Integrity and Reconciliation

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Architecture baseline:** `docs/architecture.md` (v3 with late-arrival strategy amendment)  
**Dependencies:** Phase 1 Foundation, Phase 2 Ingestion, updated Phase 3 Transformation, Phase 4 Data Quality, updated Phase 5 Error Handling  
**Environment:** AWS Databricks, Unity Catalog `asx_dev`, **dev only**  
**Status:** Planning complete; no implementation or test result is claimed complete  
**Delivery mapping:** Authored in overall Planning Step 2; implemented during Hardening Step 6, automated during Step 7.

## 1. Objective

Build an auditable operational monitoring layer for the `^AXJO` five-minute Yahoo Finance → Kafka → Bronze → Silver → Gold lakehouse. Track job runs, market-hours freshness, Kafka and Delta integrity, trading-session completeness, late-arrival distributions, Historical Backfill backlog and recovery outcomes. Generate actionable, deduplicated alerts and SQL monitoring views.

**New architecture alignment:** A **30-minute operational lateness classification** and **24-hour automatic correction window** govern routing, not Spark state retention or data validity. Valid records older than 24 hours remain available in Bronze and a controlled historical work-item workflow. Silver uses checkpointed `foreachBatch` + idempotent `MERGE`, without a dedup watermark. Monitoring must distinguish **late**, **invalid**, **duplicate**, **pending historical work** and **unrecoverable source gaps**.

**Success:** An operator can tell whether the pipeline is running, which bars are current, how many arrived late, which historical items await action, whether replay fixed missing bars, whether CDF consumers are progressing, and whether Gold fact/daily/MA are consistent after corrections.

## 2. Scope and non-goals

### In scope
- Idempotent run logging to `asx_dev.ops.pipeline_runs`.
- Sydney trading-session-aware freshness checks in `ops.freshness_results`.
- Per-partition Kafka offset and Silver/Gold uniqueness checks in `ops.integrity_results`.
- Late-arrival classification metrics, correction counts, historical backlog and replay outcomes.
- End-of-day (EOD) expected-slot reconciliation, controlled replay request and post-replay recheck.
- Deduplicated alerts in `ops.alerts` and read-only SQL monitoring queries.
- Dev-only Databricks Jobs schedules and isolated unit/integration tests.

### Out of scope
- Implementing producer, Silver/Gold transforms, DQ rules or Historical Backfill itself (Phases 2–5).
- Treating age >24 hours as a DQ failure or automatically running unapproved backfills.
- Production paging infrastructure, multi-region DR, `prod`, Terraform or CI/CD implementation (Phase 7).
- Assuming Yahoo Finance always publishes exactly 72 bars on every weekday.

**Ownership:** Phase 3 emits arrival/correction classifications and Silver/Gold changes; Phase 4 emits DQ and gate results; Phase 5 owns work-item/replay execution; Phase 6 observes, reconciles, alerts and schedules checks. Monitoring must not implement a second transformation path.

## 3. Monitoring architecture

```mermaid
flowchart TD
  J[Databricks jobs and tasks] --> PR[(ops.pipeline_runs)]
  B[(Bronze Kafka records)] --> IC[Integrity checks]
  S[(Silver valid bars)] --> IC
  S --> FR[Freshness checks]
  G[(Gold fact / daily / MA)] --> FR
  S --> LA[Arrival classification metrics]
  H[Phase 3/5 historical work items] --> LA
  H --> RC[Recovery outcome checks]
  S --> EOD[Market-calendar EOD reconciliation]
  EOD -->|approved bounded replay request| RP[Phase 5 Historical Backfill]
  RP --> RC
  RP --> EOD
  IC --> IR[(ops.integrity_results)]
  FR --> FS[(ops.freshness_results)]
  LA --> LM[Operational metrics / approved Ops contract]
  EOD --> ER[EOD result contract]
  PR --> A[Alert evaluation]
  IR --> A
  FS --> A
  LM --> A
  ER --> A
  RC --> A
  A --> AL[(ops.alerts)]
  PR --> SQL[sql/monitoring.sql]
  LM --> SQL
  ER --> SQL
  AL --> SQL
```

**Architecture change control:** The ten approved Ops tables, their logical schemas and creation owners are defined in `docs/architecture-decisions.md` (ADR-005) and `docs/architecture.md`. Phase 3 creates `ops.historical_work_items`; Phase 6 consumes that table and creates `ops.reconciliation_results`. Phase 5 creates `ops.pipeline_runs`; Phase 6 verifies and extends its logging integration without recreating or independently redefining the table. Any **additional** Ops table, such as a separate `ops.late_arrival_results`, requires an architecture review before implementation; otherwise use an approved existing Ops contract.

## 4. Operational metrics and table contracts

### 4.1 `asx_dev.ops.pipeline_runs`

Suggested fields: `run_id`, `attempt_id`, `pipeline`, `task`, `status`, `started_at`, `ended_at`, `duration_ms`, `rows_in`, `rows_out`, `rows_rejected`, `batch_id`, `source_version_start`, `source_version_end`, `checkpoint_path`, `error_code`, `error_message`, `details`.

- Upsert by stable attempt identity; distinguish a retry from a new logical run.
- `SKIPPED` outside trading hours does not mean a new bar was ingested.
- Logging failure must not hide the original processing error; use sanitized Databricks task-log fallback.
- Include historical replay ID/incident ID in structured details when applicable.

### 4.2 `asx_dev.ops.freshness_results`

Suggested fields: `check_id`, `dataset`, `checked_at`, `last_event_ts`, `last_ingested_at`, `lag_minutes`, `sla_minutes`, `market_session_state`, `status` (`FRESH`, `STALE`, `NO_DATA`, `NOT_APPLICABLE`, `ERROR`), `run_id`, `details`.

Keep event-time currency separate from processing-time delay. Missing data is `NO_DATA`, not a fake zero lag. Out-of-session checks are `NOT_APPLICABLE`, not stale.

### 4.3 `asx_dev.ops.integrity_results`

Suggested fields: `check_id`, `dataset`, `topic`, `partition`, `offset_start`, `offset_end`, `expected_offsets`, `observed_offsets`, `missing_offsets`, `duplicate_business_keys`, `status`, `checked_at`, `details`.

Kafka offsets are per (`topic`, `partition`). Account for retention, source starting offsets, read isolation and possible control records before declaring a confirmed gap. Silver/Gold uniqueness is a separate invariant.

### 4.4 Late-arrival and historical-work metrics

Monitor the following **logical metrics**, using the approved Ops schema or a reviewed new contract:

| Metric | Meaning | Source |
|---|---|---|
| `arrival_normal_count` | Valid arrivals with operational age `<=30m` | Phase 3 classification |
| `arrival_late_auto_count` | Valid arrivals `>30m` and `<=24h` automatically processed | Phase 3 |
| `arrival_historical_pending_count` | Valid arrivals `>24h` routed to historical work | Phase 3/5 |
| `arrival_delay_minutes` | Event age from recorded arrival/processing time minus UTC `bar_ts` | Phase 3 |
| `arrival_delay_p50/p95/p99` | Observed latency distribution over an explicit sample/window | Monitoring aggregate |
| `duplicate_noop_count` | Identical business-key records ignored | Phase 3 |
| `correction_accepted_count` | Changed OHLCV accepted under ADR-001 Last Arrival Wins using the original Kafka offset. | Phase 3 |
| `correction_conflict_count` | Same-key records with incomparable cross-partition ordering requiring review. | Phase 3/4 |
| `historical_backlog_open_count` | Pending/approved/running historical items | Phase 5 work items |
| `historical_oldest_pending_age` | Age of oldest unresolved historical work item | Phase 5 work items |
| `backfill_completed/failed/unrecoverable_count` | Verified recovery outcomes | Phase 5 audit |
| `gold_correction_lag` | Time from accepted Silver correction to matching Gold publication | CDF cursor + Gold run metadata |

**Counting semantics:** Specify whether counts represent raw Kafka events, distinct business keys or processing attempts; do not sum retries as new business arrivals. Percentiles must be calculated from a defined observation window and only when a nonempty sample exists. If sample size is small, report sample count with percentiles. Do not report synthetic market observations as real monitoring evidence.

**Classification is not DQ:** `>30m` and `>24h` are not failed validation rules. A valid >24-hour record should have a traceable historical work item, not an age-only `ops.quarantine` row. Unresolved correction conflicts can legitimately appear in quarantine under Phase 4 policy.

### 4.5 `asx_dev.ops.alerts`

Suggested fields: `alert_id`, `dedup_key`, `alert_type`, `severity`, `dataset`, `first_seen_at`, `last_seen_at`, `occurrence_count`, `status` (`OPEN`, `ACKNOWLEDGED`, `RESOLVED`), `run_id`, `source_check_id`, `message`, `details`.

Initial proposed dedup window: **24 hours** per alert type/entity, while incrementing occurrence count. This is an alert-notification policy, **not** the 24-hour automatic late-processing window. Critical new incidents must still be distinguishable; no secrets or raw credentials in alerts.

### 4.6 EOD reconciliation result

Suggested logical fields: `recon_id`, `symbol`, `trading_date_sydney`, `session_type`, `expected_count`, `actual_distinct_count`, `missing_bar_ts`, `unexpected_bar_ts`, `replay_attempted`, `replay_run_id`, `status` (`OK`, `BACKFILLED`, `GAP`, `NOT_APPLICABLE`, `ERROR`), `checked_at`, `details`.

Persist using an architecture-approved Ops contract. `BACKFILLED` requires an actual successful **post-replay recheck**, not merely a submitted replay job.

## 5. Freshness and market calendar

### 5.1 Planned SLAs

| Dataset | Target | Applicable period |
|---|---|---|
| `asx_dev.silver.asx_index_5m` | **5 minutes** | Eligible Sydney session, after completed-bar/source lag grace |
| `asx_dev.gold.fact_asx_index_5m` | **120 minutes** | Eligible session and defined hourly Gold publication window |

Read targets from `config/data_slas.json`. These are **planned SLAs**, not observed performance, and are independent of the **30-minute lateness classification** and **24-hour automatic correction window**. For example, a bar can breach the 5-minute Silver freshness target while still qualifying for automatic late processing.

### 5.2 Session rules

- Use `Australia/Sydney` with DST-safe conversion. Normal full session reference: 10:00–16:00, with bar starts 10:00 through 15:55 (**72 expected slots**).
- Verify exchange holidays and shortened sessions with an approved calendar. Do not assume all weekdays have 72 bars.
- Do not alert while the current 5-minute bar is still forming; allow a configurable provider publication grace period.
- Outside applicable hours, record `NOT_APPLICABLE`; first eligible no-data state is `NO_DATA` until grace period expires.
- Track last Silver event timestamp and last Silver ingestion timestamp separately, and likewise for Gold.
- Distinguish provider delay, ingestion backlog and Gold publication lag before classifying an incident.

**Open decision:** Choose and verify the market calendar and any Yahoo-specific missing-bar exceptions before enforcing strict session completeness.

## 6. Integrity and correction checks

### Kafka offset integrity

1. Inspect bounded Bronze records per (`topic`, `partition`).
2. Compare observed offsets with expected ranges per partition, considering retention and read isolation.
3. Record anomalies and their confidence/qualification; do not treat every offset gap as certain data loss.
4. Write passing as well as failing results.

### Silver / Gold consistency

- Verify one Silver/Gold fact/MA record per (`symbol`, `bar_ts`), and one daily Gold record per (`symbol`, Sydney trading date).
- Compare recent Bronze records, Silver valid/rejected/historical-pending counts and Gold publication counts using appropriate dedup/quality adjustments; raw counts need not match.
- Monitor `ops.watermarks` **Delta CDF commit-version cursors** independently for each consumer. These are not Spark event-time watermarks.
- Detect CDF progress stalls when eligible Silver changes exist, but avoid false alarms during normal no-input periods.
- For accepted historical corrections, verify fact update, affected Sydney-day aggregate and up to 19 following MA20 output bars have been recomputed and published.
- Alert if a historical work item is marked `COMPLETED` but its post-run Silver/Gold reconciliation has not passed.

## 7. Late-arrival monitoring and backlog policy

### 7.1 Classification metrics

- Use the Phase 3 source of truth for `arrival_time`, UTC `bar_ts`, source-publication grace and classification; do **not** recalculate a different lateness policy in Phase 6.
- Normal: age `<=30m`; automatic late: `>30m <=24h`; historical pending: `>24h`.
- Record sample count and observed delay distribution by session/date. An identical replay should not inflate unique business-arrival counts.
- Separate **source lateness** from **pipeline processing lag** where timestamps permit; do not infer source delay from Bronze ingestion time alone without documenting the limitation.
- Track accepted correction counts and unresolved precedence conflicts separately from invalid-record counts.

### 7.2 Historical work-item backlog

- Track work-item status: `PENDING`, `APPROVED`, `RUNNING`, `COMPLETED`, `FAILED`, `UNRECOVERABLE` (or the Phase 5 approved equivalents).
- Report open count, oldest pending age, affected trading dates, source availability and retry attempts.
- Escalate persistent/aging backlog through a **configurable** threshold. Do not invent a production-grade SLA; propose an initial dev threshold only after observing actual workloads.
- Do not auto-execute an operator-controlled Historical Backfill solely because an alert fired.
- `UNRECOVERABLE` means source history is genuinely unavailable after checked alternatives, not that the record was merely older than 24 hours.

### 7.3 Recovery metrics

- Capture replay requested/approved/started/completed/failed, source selected (`bronze`, `kafka`, `yahoo`), bounded interval and incident ID.
- Count distinct keys inserted/updated/no-op, failed DQ records, affected Gold dates/MA rows and unresolved gaps.
- Track time from approved backfill to verified Gold publication, not just job submission.
- Alert on a failed replay, missing source coverage, unsafe cursor state or repeated unresolved work item.

## 8. End-of-day reconciliation and replay

**File:** `ops/recon_eod.py`

1. Determine the actual Sydney trading date, verified calendar and provider publication lag; schedule after market close.
2. Generate expected **bar-start** timestamps for that session. A normal full session has 72 slots; holidays/short sessions have different expected sets.
3. Compare distinct valid Silver `bar_ts` against expected slots; record missing and unexpected bars.
4. Record `OK` when complete, `NOT_APPLICABLE` for a non-trading session, or `GAP` when incomplete.
5. Inspect existing historical work items and source coverage before requesting replay. A missing Silver bar may already be pending approved Historical Backfill.
6. Invoke the **Phase 5 bounded replay interface**: dry-run first, then execute only under its explicit approval policy. Proposed maximum lookback: **5 days**, subject to actual Bronze/Kafka/Yahoo availability. This limit is an operational search bound, **not** the 24-hour automatic processing cutoff.
7. Re-run reconciliation after replay and after the required Gold updates/gates. Record `BACKFILLED` only when expected Silver slots and required downstream results are verified; otherwise `GAP` or `ERROR` with cause.
8. Record replay ID, before/after counts, source coverage and unresolved slots. Do not fabricate missing bars or mark an unapproved replay as completed.

**Data-provider caveat:** A theoretically expected session slot may not have a published Yahoo bar. Distinguish provider omission from ingestion loss and document approved exceptions rather than synthesizing OHLCV data.

## 9. Alerting and operational SQL

### Initial alert catalog

| Alert | Trigger | Behavior |
|---|---|---|
| `PIPELINE_FAILED` | Failed Databricks task/run | Error with run/task/error code |
| `SILVER_STALE` | 5-minute freshness target breached during eligible session | Warn/error after grace period |
| `GOLD_STALE` | 120-minute Gold target breached in applicable window | Warn/error |
| `KAFKA_OFFSET_GAP` | Confirmed per-partition offset anomaly | Error with retention qualification |
| `DUPLICATE_BUSINESS_KEY` | Duplicate Silver/Gold key | Critical |
| `CDF_PROGRESS_STALLED` | Eligible Silver changes not reflected in consumer progress | Error |
| `DQ_GATE_FAILED` | Critical gate `FAIL`/`ERROR` | Block publication and alert |
| `EOD_GAP` | Missing expected slots remain after approved reconciliation/replay | Error |
| `HISTORICAL_BACKLOG_AGING` | Pending work exceeds configured backlog threshold | Warning; **not** age-only DQ failure |
| `HISTORICAL_BACKFILL_FAILED` | Approved replay failed or did not verify | Error/critical based on impact |
| `CORRECTION_CONFLICT` | Changed same-key values have incomparable source ordering | Review required |
| `GOLD_CORRECTION_INCOMPLETE` | Historical correction accepted but required Gold outputs not reconciled | Error |
| `SOURCE_HISTORY_UNAVAILABLE` | Bounded source checks confirm no recoverable history | Critical/operational gap |

A 24-hour alert dedup window must not be confused with the 24-hour automatic late-data window. A stored `ops.alerts` row does not prove an email/webhook notification was delivered; test notification transport separately if configured.

### `sql/monitoring.sql` deliverables

- Recent runs, failures, retries, duration and processed/rejected counts.
- Latest Silver/Gold event time, ingestion time and freshness status.
- Kafka offset anomalies and duplicate business keys.
- Per-consumer CDF cursor and Gold correction progress.
- DQ failures and quarantine counts, **excluding valid historical work items from DQ failure totals**.
- Normal/automatic-late/historical-pending counts and observed delay distribution.
- Historical backlog by status, oldest pending item, replay outcome and unresolved source gaps.
- EOD reconciliation by Sydney trading date, including post-replay verification.
- Open/acknowledged/resolved alerts and occurrence counts.

Use read-only SQL in `asx_dev`. SQL Warehouse can inspect data; Python Spark streaming jobs require suitable job compute.

## 10. Files and interfaces

| File | Responsibility |
|---|---|
| `src/asx_index/ops.py` | Idempotent run logging, Ops results, historical-work-item metrics and alert upserts |
| `config/asx_index.json` | `streaming_lateness_minutes=30`, `automatic_late_processing_hours=24`, `historical_backfill_enabled=true` |
| `config/data_slas.json` | Independent Silver/Gold freshness targets, grace periods and calendar applicability |
| `ops/freshness_checks.py` | Market-session-aware freshness checks |
| `ops/pipeline_integrity_checks.py` | Kafka per-partition offsets, unique keys and CDF progress |
| `ops/recon_eod.py` | Expected-slot comparison, replay request and post-replay verification |
| `ops/backfill_replay.py` | Phase 5 approved execution; monitoring must call, not duplicate, this tool |
| `sql/monitoring.sql` | Read-only operational queries |
| `resources/asx_index.jobs.yml` | Dev-only monitoring/EOD schedules, retries, concurrency and notifications |
| `tests/unit/test_monitoring.py` | Run logging, freshness, delay classification and alerts |
| `tests/unit/test_integrity.py` | Offset/unique-key/CDF progress checks |
| `tests/unit/test_recon_eod.py` | Trading calendar, gaps and replay verification |
| `tests/unit/test_late_arrivals.py` | Shared 30-minute/24-hour boundary fixtures from Phase 3 |
| `tests/integration/test_monitoring_on_databricks.py` | Isolated Ops writes, historical backlog and EOD/alert tests |
| `README.md` | Operator monitoring, backlog and reconciliation runbook |

**Interface rule:** Monitoring reads the canonical Phase 3 classification and Phase 5 work-item states. Do not add independent business logic for deduplication, corrections or replay in `ops/` monitoring scripts.

## 11. Implementation tasks (small, sequential, testable)

### M1. Confirm Ops contracts, lateness metrics and market calendar

1. Inspect actual Phase 3–5 schemas, event timestamps, historical work items, CDF cursors and recovery audit fields.
2. Freeze Ops result fields, alert dedup semantics, lateness metric counting units and retention.
3. Select/verify ASX holiday/shortened-session calendar and provider lag handling.
4. Approve any new permanent reconciliation/late-metrics Ops table in architecture before coding.

**Evidence:** Reviewed schemas, classification source of truth and calendar fixtures.  
**Commit:** `docs: align monitoring with late-arrival and recovery contracts`.

### M2. Implement structured pipeline run logging

1. **Verify and extend** the existing `ops.pipeline_runs` table created by **Phase 5**; use its ADR-005 schema and idempotent status updates. Phase 6 must not independently redefine or recreate this table.
2. Record run/attempt IDs, duration, row counts, source CDF versions, errors and replay/incident references.
3. Distinguish successful, failed, retrying, skipped and recovery runs.
4. Test fallback logging and retries without duplicate attempt rows.

**Evidence:** One successful and one failed dev run have accurate Ops records in the Phase 5-owned table; no duplicate schema definition or recreation.  
**Commit:** `feat: persist ASX pipeline and recovery run metrics`.

### M3. Implement session-aware freshness checks

1. Read Silver 5-minute and Gold 120-minute planned targets from `config/data_slas.json`.
2. Use Sydney calendar, completed-bar grace, event time and ingestion time separately.
3. Write `FRESH`, `STALE`, `NO_DATA`, `NOT_APPLICABLE`, `ERROR` outcomes.
4. Test session open/close, weekends, holidays, early closes, DST and source delay.

**Evidence:** In-session stale data is detected without out-of-hours false alerts.  
**Commit:** `feat: add market-aware ASX freshness monitoring`.

### M4. Implement Kafka, Silver and CDF integrity checks

1. Compare Bronze Kafka offsets **per topic-partition** with documented retention/isolation assumptions.
2. Check Silver/Gold business-key uniqueness and CDF consumer progress.
3. Add correction-completeness checks for Gold fact/daily/MA after accepted Silver changes.
4. Persist passing and failing integrity results; test multiple partitions and delayed/no-input periods.

**Evidence:** Injected offset anomaly, duplicate key and incomplete Gold correction are detected.  
**Commit:** `feat: monitor ASX Kafka Delta and correction integrity`.

### M5. Implement EOD reconciliation and historical-backlog awareness

1. Generate verified Sydney trading-session bar slots (72 only on a normal full day).
2. Compare distinct Silver bars with expected slots; inspect pending historical work before replay.
3. Call Phase 5 bounded replay in dry-run mode and follow its approval rules for execution.
4. Recheck Silver and required Gold results; mark `BACKFILLED` only after verification.
5. Test holiday, shortened session, missing bars, valid >24-hour pending work and unavailable source history.

**Evidence:** Gap and historical-pending cases are distinguished; replay/recheck status is accurate.  
**Commit:** `feat: reconcile ASX sessions with controlled backfill awareness`.

### M6. Implement lateness, backlog and deduplicated alerts

1. Aggregate normal/late-auto/historical-pending counts, observed delay distribution, corrections and duplicates.
2. Track work-item status, oldest pending age, completed/failed/unrecoverable replays and Gold correction lag.
3. Add alerts for backlog aging, replay failure, source-history unavailability and incomplete Gold correction, alongside existing failures/freshness/integrity alerts.
4. Implement 24-hour notification dedup with occurrence counts; keep alert policy independent of lateness window.
5. Test same incident repetition, distinct critical incidents, resolution/reopen and no secret leakage.

**Evidence:** Valid late data is counted operationally, not as DQ failure; repeat alert is deduplicated.  
**Commit:** `feat: monitor late arrivals historical backlog and alerts`.

### M7. Add SQL monitoring and dev schedules

1. Implement `sql/monitoring.sql` queries for runs, freshness, offsets, DQ, late distributions, backlog, EOD, corrections and alerts.
2. Define dev-only monitoring and after-close EOD Jobs with verified Sydney timezone/DST behavior.
3. Prevent overlapping reconciliation/backfill runs; never auto-run destructive recovery merely because an alert fired.
4. Verify SQL Warehouse for read-only inspection and job compute for Python Spark tasks.

**Evidence:** Queries return expected isolated test results; schedules align with trading sessions.  
**Commit:** `feat: add late-aware ASX monitoring SQL and schedules`.

### M8. Fault-injection integration and handoff

1. Run offline tests and lint.
2. In isolated dev resources, inject stale data, offset anomaly, duplicate key, automatic late correction, valid >24-hour historical item, failed backfill and incomplete Gold correction.
3. Verify Ops metrics, alert dedup, EOD recheck, DQ separation and replay audit.
4. Record actual run IDs, timestamps, table versions, before/after counts and blockers; update README and architecture decisions.

**Evidence:** Reproducible healthy and failure monitoring reports, including one historical-backlog-to-verified-recovery scenario.  
**Commit:** `test: verify late-aware ASX monitoring end to end`.

## 12. Testing strategy

### Local tests

```powershell
python -m pytest tests/unit/test_monitoring.py tests/unit/test_integrity.py tests/unit/test_recon_eod.py tests/unit/test_late_arrivals.py -q
ruff check src/asx_index ops tests/unit
```

**Required fixtures**
- Fresh/stale/no-data/out-of-session, source grace period, holiday, early close and DST.
- Exactly 30 minutes, just over 30 minutes, exactly 24 hours, just over 24 hours; source lag and clock skew.
- Replayed identical event does not inflate distinct business-arrival counts.
- Valid >24-hour record appears as historical pending, **not** age-only quarantine/DQ failure.
- Two Kafka partitions, confirmed offset anomaly, retention ambiguity and duplicate Silver key.
- Gold CDF cursor stall, corrected daily/MA values and incomplete correction.
- Full normal 72-slot session, missing slot, shortened session and source-unavailable gap.
- Replay requested but not executed; replay failed; replay succeeded and verified; repeat replay no-op.
- Repeated alert within dedup window, independent critical alert, alert resolved/reopened.

### Databricks integration (opt-in, dev only)

- Use isolated tables, test data and unique checkpoint paths; do not alter live checkpoints.
- Confirm Ops writes are idempotent and monitoring reads do not mutate business tables.
- Inject a valid >24-hour event; verify work-item backlog, age classification and no DQ false positive.
- Execute an explicitly approved isolated Phase 5 backfill; verify Gold correction and post-replay reconciliation.
- Inject failure and verify `pipeline_runs`, integrity/freshness/alert records and read-only SQL visibility.
- Test schedule timezone and notification delivery separately from alert-row creation.
- Record actual workspace/run IDs, versions, expected/actual values and cleanup. Missing infrastructure is a **blocker**, not a pass.

## 13. Acceptance criteria / Definition of Done

- [ ] Run status, attempts, durations, counts and errors are persisted idempotently.
- [ ] Silver 5-minute and Gold 120-minute freshness targets are configured and evaluated only when applicable.
- [ ] Source event time and ingestion time are tracked separately.
- [ ] Holiday, shortened session, DST and source-publication grace are handled under an approved calendar policy.
- [ ] Kafka offset checks operate per topic-partition and qualify retention/isolation ambiguity.
- [ ] Silver/Gold duplicate business keys and stalled CDF consumers are detectable.
- [ ] 30-minute/24-hour classification is monitored as operational lateness, **not Spark watermark or DQ rejection**.
- [ ] Normal, automatic-late and historical-pending counts are defined with explicit counting units and test coverage.
- [ ] Valid >24-hour events are visible in historical backlog, not incorrectly counted as invalid/quarantined merely for age.
- [ ] Historical work-item states, oldest pending age, replay outcomes and unrecoverable gaps are observable.
- [ ] Accepted historical corrections are checked for Gold fact, daily and MA5/MA20 consistency.
- [ ] EOD reconciliation uses the correct Sydney session slot set; 72 applies only to a normal full session.
- [ ] `BACKFILLED` requires verified Silver/Gold recheck after approved replay.
- [ ] Alerts cover backlog aging, failed replay and incomplete Gold correction with deduplication.
- [ ] No monitoring alert automatically bypasses operator approval for Historical Backfill.
- [ ] `sql/monitoring.sql` contains working read-only queries and dev schedules are DST-aware.
- [ ] Unit/lint and isolated Databricks integration tests pass, or blockers are explicitly recorded.
- [ ] No secrets, destructive checkpoint resets or unapproved architecture changes are committed.
- [ ] Evidence, documentation and Git commits reflect verified behavior.

**Completion gate:** Demonstrate a healthy monitoring cycle, one detected operational failure, and one valid historical (>24-hour) item tracked from backlog through an approved replay to verified Gold correction, without misclassifying it as a DQ failure.

## 14. Risks, decisions and Phase 7 handoff

| Risk / decision | Treatment | Owner |
|---|---|---|
| Trading calendar/provider exceptions | Verify holidays/partial sessions and missing-bar behavior before strict EOD checks | Phase 6 |
| Source lag vs processing lag | Use distinct timestamps and document uncertainty | Phase 3 / Phase 6 |
| Counting duplicates/retries | Define raw-event vs distinct-key vs attempt metrics | Phase 6 |
| Historical work-item storage | Reuse approved contract or update architecture before adding a table | Phase 3 / Phase 5 / Phase 6 |
| Alert noise | Configurable backlog thresholds, severity and dedup; notification transport separately verified | Phase 6 |
| Missing source history | Keep `UNRECOVERABLE` and unresolved gap visible; no fabricated bars | Phase 5 / Phase 6 |
| Replay safety | Call Phase 5 approval/locking; do not implement replay in monitoring | Phase 5 / Phase 6 |
| Operational cost | Bound scans, use incremental results and reasonable schedules | Phase 6 |
| Automated deployment | Package dev-only monitoring jobs and integration tests through DAB/GitHub Actions | Phase 7 |

### Handoff to Phase 7: Deployment

Provide approved Ops schemas, monitoring scripts, read-only SQL, Sydney-time schedules, alert policies, lateness/backlog metrics, recovery references and isolated integration tests. Phase 7 packages them as dev-only Databricks Jobs and GitHub Actions checks. Historical Backfill remains a **separately invoked, approval-controlled** job rather than an automatically triggered response to monitoring alerts.


## Architecture Decision Alignment (ADR-001 to ADR-005)

**Normative reference:** `docs/architecture-decisions.md`. Where an earlier planning sentence is ambiguous, the following decisions govern implementation and acceptance tests.

- **ADR-001:** Identical OHLCV is a no-op; changed OHLCV follows **Last Arrival Wins using the original Kafka offset within the same topic-partition**. Preserve topic/partition/offset in Silver. An older replay cannot overwrite a newer accepted source event; cross-partition same-key ordering requires explicit review.
- **ADR-002:** Gold consumers `gold_fact`, `gold_daily`, `gold_ma` each have an independent CDF commit-version cursor in `ops.watermarks`; each advances only after its own successful target write and matching DQ gate. Cross-table readiness is derived from all three, not one cursor.
- **ADR-003:** Historical Backfill is a **manual, unscheduled, dry-run-first, approval-controlled** Phase 5 job. Pause Silver and affected Gold writers, allow Bronze to continue, execute the bounded replay through shared transformations, verify, then resume existing checkpoints/cursors.
- **ADR-004:** Both normal updates and approved backfill call **one shared MA5/MA20 incremental recomputation function**, refreshing the corrected bar and up to 19 subsequent observed outputs for MA20.
- **ADR-005:** Ops table creation owners and logical schema contracts are fixed in the ADR document: Phase 3 `watermarks`, `historical_work_items`; Phase 4 `quarantine`, `dq_results`, `dq_gate_results`; Phase 5 `pipeline_runs`; Phase 6 `freshness_results`, `integrity_results`, `reconciliation_results`, `alerts`. Delta `MERGE`/conditional writes enforce idempotency; logical primary keys alone do not.

**Scope for Phase 6:** Create monitoring Ops tables and observe independent consumer progress/backfill states.


---

**Sources:** Updated `docs/architecture.md` (late-arrival strategy amendment), updated Phase 1/3/4/5 plans, and original Phase 6 monitoring scope.  
**Development discipline:** small task → code → test → update docs/status → Git commit. Architectural changes require explicit review before implementation.

### Fully published readiness and Gold semantic checks

Monitor the three independent cursors `gold_fact`, `gold_daily`, `gold_ma` separately. `fully_published_version` is the **minimum** committed CDF version only when all three consumers are initialized and their matching gates passed; otherwise `NOT_READY`. This is a readiness metric, not cross-table atomicity. A failed MA consumer must not prevent fact/daily cursor progress. Monitor MA warm-up NULL values (one row per bar; MA5/MA20 NULL before 5/20 observed bars) and daily `volume_data_complete` (any missing volume → daily volume NULL). Add isolated tests for lagging MA, incomplete publication and partial-null daily volume.
