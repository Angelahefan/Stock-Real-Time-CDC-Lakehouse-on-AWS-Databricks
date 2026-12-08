# Phase 5 Capability Plan: Error Handling and Recovery

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Architecture baseline:** `docs/architecture.md` (v3 with late-arrival strategy amendment)  
**Dependencies:** Phase 1 Foundation, Phase 2 Ingestion, updated Phase 3 Transformation, Phase 4 Data Quality  
**Environment:** AWS Databricks, Unity Catalog `asx_dev`, **dev only**  
**Status:** Development plan; implementation and tests are not claimed complete  
**Delivery mapping:** Written in overall Planning Step 2; implemented mainly during Hardening Step 6, building on MVP retries.

## 1. Objective

Make the `^AXJO` five-minute Yahoo Finance → Kafka → Bronze → Silver → Gold pipeline safely recoverable from source and broker failures, interrupted streaming tasks, incomplete writes, missing checkpoints, expired CDF history, invalid data, and incorrect Delta outputs. Implement a **separate, operator-controlled Historical Backfill** that can update Silver and all affected Gold outputs regardless of event age, without weakening normal streaming safeguards.

**Success:** An operator can identify the last known-good source position, replay a bounded interval through the **same Phase 3 parsing, validation, ADR-001 source-offset ordering and Silver `MERGE` logic**, correct Gold fact/daily/MA, and verify that repeated recovery produces the same business result. Failures must be visible; no silent skipping, fabricated bars, checkpoint deletion, premature CDF cursor advancement or DQ-gate bypass.

## 2. Scope and non-goals

### In scope
- Stable error taxonomy, structured failure metadata, bounded retries and nonzero task failures.
- Normal streaming recovery with existing Kafka/Bronze/Silver checkpoints.
- Historical work-item review and operator-approved replay for valid bars older than 24 hours.
- Source selection and retention checks for Bronze, Kafka and Yahoo historical data.
- Idempotent Silver `MERGE` and Gold fact/daily/MA recomputation during backfill.
- CDF commit-version cursor recovery after partial Gold writes.
- Controlled checkpoint reconstruction and reviewed Delta `RESTORE` / forward correction.
- Fault-injection unit and isolated Databricks integration tests.

### Out of scope
- Reimplementing the producer, medallion transformations or DQ rule engine (Phases 2–4).
- Complete freshness dashboards, alerts, Kafka integrity and EOD scheduling (Phase 6).
- GitHub Actions and production deployment (Phase 7).
- Guaranteeing historical recovery beyond Yahoo/Kafka/Bronze retention, or reconstructing missing market prices.

**Design boundary:** The **30-minute** classification and **24-hour** automatic correction window are operational routing policies, **not Spark watermarks**. Silver does not depend on `.withWatermark()` for deduplication. Historical Backfill may process data of any age if the source still contains it and execution is approved.

## 3. Recovery architecture

```mermaid
flowchart TD
  Y[Yahoo Finance] --> P[Producer]
  P --> K[(Kafka: asx_index_5m)]
  K --> B[(Bronze raw records)]
  B --> C[Validate + classify age]
  C -->|<=24h valid| S[Silver foreachBatch + MERGE]
  C -->|>24h valid| H[Durable historical work item]
  C -->|invalid/conflict| Q[(ops.quarantine)]
  H --> R[Operator-approved backfill job]
  B --> R
  K -.-> R
  Y -.-> R
  R -->|same Phase 3 validation/MERGE| S
  S -->|CDF versions| G[Gold fact + daily + MA correction]
  G --> W[(ops.watermarks)]
  E[Incident / operator] --> I[Inspect source, offsets, checkpoints, Delta history]
  I --> R
  I --> CR[Controlled checkpoint recovery]
  I --> DR[Reviewed Delta restore / forward correction]
```

### Non-negotiable invariants

1. Silver and Gold fact/MA: at most one business record per (`symbol`, `bar_ts`); daily Gold: one per (`symbol`, Sydney trading date).
2. Bronze retains the raw Kafka event, including valid records older than 24 hours, subject to retention policy.
3. A valid old record is **not** quarantined merely for age. `ops.quarantine` is for invalid payloads or unresolved source-correction conflicts.
4. An approved replay reuses Phase 3's Silver `MERGE`, deterministic correction-precedence policy, and DQ checks. No direct Gold insert shortcut.
5. Accepted Silver changes reach Gold through CDF or an explicitly reconciled rebuild; daily and MA are recalculated for affected ranges.
- Each CDF consumer cursor advances **only after its own** target write and matching DQ gate PASS; other consumers may fail or lag independently. Retries of the same version range are idempotent.
7. Checkpoint offsets, Kafka topic-partition offsets and CDF Delta versions are different progress markers; never interchange them.
8. Recovery cannot fabricate unavailable historical data or silently skip an expired CDF range.
9. Recovery writes and live jobs must be serialized or otherwise protected against conflicting updates and cursor races.

## 4. Late-arrival and historical recovery policy

| Data condition | Normal streaming | Phase 5 recovery responsibility |
|---|---|---|
| Arrival age <= 30 minutes | Validate, Silver `MERGE`, downstream Gold correction | Normal retry/restart only if failure |
| >30 minutes and <=24 hours | Automatic Silver `MERGE`; record lateness classification | Recover failed batches; verify Gold corrections |
| >24 hours, valid | Preserve Bronze and create durable historical work item; no automatic Gold mutation | Controlled Historical Backfill, any age, subject to source availability |
| Invalid record / unresolved correction | Phase 4 quarantine or fail policy | Review/remediate then revalidate; never bypass DQ |
| Same key, identical OHLCV | No-op duplicate | Repeated replay remains no-op |
| Same key, changed OHLCV | Apply ADR-001 Last Arrival Wins using the **original Kafka offset within the same partition**; ignore older-offset replay | Update Silver and recompute Gold for newer offsets; review only incomparable cross-partition ordering |

**Age calculation:** `arrival_or_processing_time_utc - bar_ts_utc` with documented source-publication grace period and a consistent clock. Exactly 30 minutes belongs to normal classification; exactly 24 hours remains eligible for automatic correction. Negative apparent ages and clock skew are recorded and handled explicitly.

**Historical work-item contract:** Use an architecture-approved durable Ops table or existing compatible Ops contract. Each item needs a deterministic ID, Kafka (`topic`, `partition`, `offset`) provenance, business key, UTC bar time, classification reason, detected time, status (`PENDING`, `APPROVED`, `RUNNING`, `COMPLETED`, `FAILED`, `UNRECOVERABLE`), incident/replay IDs and outcome. Do not silently create a new permanent table without updating `docs/architecture.md`.

## 5. Error taxonomy and severity

| Error class | Examples | Default response |
|---|---|---|
| `SOURCE_TRANSIENT` | Yahoo timeout / network failure | Bounded retry; record missing interval |
| `SOURCE_UNAVAILABLE` | Empty provider response, intraday history expired | Distinguish market closure from source gap; never fabricate bars |
| `KAFKA_TRANSIENT` | Broker timeout / producer buffer pressure | Bounded retry; count only acknowledged sends |
| `KAFKA_AUTH_CONFIG` | Invalid broker credentials, ACL, TLS | Fail fast; operator fixes configuration |
| `STREAM_TRANSIENT` | Temporary Databricks compute/storage failure | Restart using existing checkpoint |
| `CHECKPOINT_INVALID` | Missing/corrupt/incompatible checkpoint | Stop and inspect; no automatic reset |
| `DATA_INVALID` | Bad JSON, OHLC violation, missing key | Phase 4 quarantine/fail behavior |
| `CORRECTION_CONFLICT` | Same business key from incomparable partitions with no deterministic source ordering | Preserve conflict for review; no arbitrary overwrite |
| `HISTORICAL_PENDING` | Valid event older than 24 hours | Create work item; **not** a DQ failure |
| `DELTA_CONFLICT` | Transient concurrent Delta write | Bounded idempotent retry |
| `CDF_GAP` | Required commit versions expired | Stop; approved snapshot/rebuild plan |
| `GOLD_PARTIAL_WRITE` | Fact committed, daily/MA/cursor failed | Replay same CDF range and reconcile all targets |
| `DQ_GATE_FAILURE` | Critical gate `FAIL` or `ERROR` | Block dependent Gold publish |
| `DATA_CORRUPTION` | Incorrect Delta output | Pause writers; review history and restore/forward correction |

Severity: **warning** for expected/recoverable conditions, **error** for failed tasks or unprocessed work, **critical** for suspected data loss, corruption, unsafe cursor state or irrecoverable gaps. Phase 6 owns notification policy.

## 6. Run and error metadata

Reuse `src/asx_index/ops.py` and `asx_dev.ops.pipeline_runs` rather than inventing separate log files.

Recommended fields: `run_id`, `attempt_id`, `pipeline`, `task`, `status`, `error_code`, `message` (sanitized), `retryable`, `attempt`, `max_attempts`, `topic`, `partition`, `offset`, `batch_id`, `checkpoint_path`, `source_version_start`, `source_version_end`, `last_committed_version`, `symbol`, `start_ts`, `end_ts`, `replay_id`, `incident_id`, `started_at`, `ended_at`, `recovery_action`, `recovery_status`.

Use status transitions such as `STARTED → RETRYING → SUCCEEDED` or `STARTED → FAILED → RECOVERING → RECOVERED/FAILED`. Make log upserts idempotent by attempt ID. Logging failures must not mask the original exception; emit a sanitized task-log fallback. Never print secrets or token-bearing endpoints.

## 7. Retry policy

| Operation | Initial budget | Safety rule |
|---|---|---|
| Yahoo fetch | **3 total attempts**, bounded exponential backoff and jitter | Do not treat provider data gaps as successful recovery |
| Kafka publish | Bounded retries, delivery acknowledgments and final flush timeout | Unacknowledged records are failures |
| Transient Delta `MERGE` | **5 total attempts** for classified conflicts | Retry only idempotent operations; fail fast on permissions/schema errors |
| Streaming task restart | Bounded Databricks job retries from same checkpoint | Never auto-delete checkpoint |
| Gold CDF processing | Re-read each consumer's last uncommitted bounded version range | Each cursor advances only after its own target and matching gate PASS |
| DQ gate | Retry infrastructure `ERROR` if transient | Never auto-retry a quality `FAIL` into a `PASS` |
| Historical Backfill | Explicit bounded replay, retryable steps only | Approval, source coverage, run lock and DQ remain mandatory |

Attempt budgets include the first call. Cap total elapsed time and avoid nested retries multiplying attempts. Make settings configurable and verify actual behavior with deterministic tests.

## 8. Recovery playbooks

### 8.1 Yahoo and Kafka producer

1. Verify Sydney market session, source publication delay and available Yahoo history.
2. Check producer errors and Kafka delivery acknowledgments.
3. Retry transient failures within the bounded budget; for missed bars invoke Phase 2's explicit `--replay` where source history permits.
4. Confirm records with an independent Kafka consumer; keep deterministic `symbol|bar_ts` keys.
5. If source history is unavailable, record an unresolved gap for Phase 6 reconciliation.

### 8.2 Kafka → Bronze

1. Inspect Databricks run, Spark progress, topic-partition offsets, Bronze last persisted raw records and checkpoint path.
2. Confirm Kafka retention covers the required offsets.
3. Restart with the **same** checkpoint; validate new Bronze rows and metadata.
4. If checkpoint or source offsets are unavailable, stop automatic retry and follow Section 10.

### 8.3 Bronze → Silver

1. Inspect Silver checkpoint, latest `foreachBatch`, Delta history, quarantine and historical work-item writes.
2. Restart from the unchanged checkpoint. Repeat batch logic idempotently: deterministic per-batch selection and Silver `MERGE` on (`symbol`, `bar_ts`).
3. For valid >24-hour records, ensure work items are not lost or duplicated after a partial failure.
4. Validate Silver uniqueness and correction-precedence decisions; do not use Spark Watermark to reject old data.
5. Reconcile any accepted Silver changes with downstream Gold CDF processing.

### 8.4 Silver CDF → Gold

1. Read `ops.watermarks` **Delta commit-version cursor** for each consumer, not a wall-clock watermark.
2. Confirm CDF versions are available and identify the first uncommitted version.
3. Rerun the bounded range through idempotent fact `MERGE`, affected Sydney-day aggregation and affected MA5/MA20 recomputation.
4. Simulate/handle crashes after any target write and before cursor update; repeat the entire logical range safely.
5. Advance cursor only after required targets and exact-version DQ gate pass; serialize overlapping runs.
6. On CDF retention gaps, stop and plan approved snapshot/rebuild; never jump cursor to the latest version silently.

### 8.5 DQ failure or conflicting correction

1. Inspect `ops.quarantine`, `ops.dq_results` and `ops.dq_gate_results` with source version and run ID.
2. Determine whether data is invalid, a correction conflict, a rule defect or an infrastructure failure.
3. Remediate the record or approved rule; revalidate via the shared Phase 3/4 path.
4. Rebuild the affected Gold candidate and rerun the gate. Only publish after a matching `PASS`.
5. Preserve original failure and remediation history. Do not manually set gate status to `PASS`.

## 9. Independent Historical Backfill (`ops/backfill_replay.py`)

**Ownership:** Phase 5 owns the operator entrypoint and execution controls. Phase 3 owns reusable parsing, validation, Silver `MERGE` and Gold recomputation. Backfill must **call those same functions**, not create a second simplified pipeline.

### 9.1 Proposed CLI contract

```text
--source bronze|kafka|yahoo
--symbol ^AXJO
--start <UTC ISO-8601>
--end <UTC ISO-8601>
--dry-run                    # default
--execute                    # explicit approval required
--incident-id <identifier>
--work-item-id <identifier>   # optional, for queued >24h events
```

These flags are a planning contract, not a claim the script exists. The tool must support a bounded interval of **any age**, but execution requires verified historical source coverage. Prefer retained Bronze; use Kafka while offsets are retained, Yahoo only within supported intraday history.

### 9.2 Dry-run plan

1. Validate `dev`, UTC interval order/size, symbol, operator identity and incident/work-item reference.
2. Inspect available Bronze/Kafka/Yahoo coverage; identify missing or duplicate source records.
3. Show estimated input rows, current Silver keys, conflicts, affected Sydney dates and MA output ranges.
4. Check Phase 4 rules and any expected Gold gate requirements.
5. Show proposed source/version boundaries, run lock, execution plan and rollback strategy.
6. Print **no credentials** and perform **no writes** in dry-run mode.

### 9.3 Approved execution

1. Require explicit `--execute`, operator approval and a lock/serialized write window to avoid racing the live Silver/Gold consumers.
2. Read the selected historical source, preserving raw provenance and deterministic IDs.
- Reuse Phase 3 parse, DQ and Silver `MERGE`. Bronze replay preserves original offsets; approved Yahoo backfill has no Kafka offset and uses a separate bounded, audited selected-key override (operator, incident, source, before/after, stable replay ID). Quarantine only invalid/conflicting records, not valid historical records because of age.
4. Ensure accepted inserts/updates become visible to the configured CDF/Gold processing path.
5. Recompute Gold fact, affected Sydney trading days and MA5/MA20 (including up to **19 subsequent observed bars** after a corrected bar).
- For each consumer, prepare its version-bound Candidate, validate and persist DQ Gate PASS **before** Gold MERGE; advance **only its own** CDF cursor after successful target write.
7. Verify unique keys, counts, corrected values, missing intervals and final versions. Mark work item `COMPLETED` only after verification; otherwise `FAILED` or `UNRECOVERABLE` with reason.
8. Release lock, record audit evidence and allow normal jobs to resume safely.

**Important implementation detail:** An explicit historical replay must override the **automatic age-routing decision**; otherwise a >24-hour bar would simply be queued again forever. It must **not** override schema validation, DQ gates or authorization. An approved Yahoo override may supersede Kafka-offset precedence **only for the approved selected keys**, with full audit; ordinary Kafka/Bronze replay remains subject to original-offset ordering.

**Idempotency:** Re-running the same approved interval twice produces identical Silver/Gold business results. Keep distinct attempt logs while avoiding duplicate work-item completion or double-counted daily volume.

## 10. Controlled checkpoint recovery (`ops/checkpoint_recovery.py`)

**Default:** read-only inspection/dry-run. Never delete or overwrite a checkpoint automatically.

Required inputs: stream, `dev` environment, old checkpoint path, proposed **new isolated** path, last known Kafka topic-partition offsets or Bronze Delta version (as applicable), bounded replay interval, source coverage, incident ID and explicit approval.

Procedure:
1. Stop affected jobs and prevent concurrent writers.
2. Record current checkpoints, source offsets, Delta versions, target counts and DQ status.
3. Verify Kafka/Bronze coverage for the full interval; prefer Bronze for downstream rebuild when Kafka retention has expired.
4. Choose the correct starting boundary for **Kafka** or **Delta** streaming source; never mix offset formats.
5. Rebuild using a new isolated checkpoint and test/staging targets where feasible.
6. Re-run shared Silver `MERGE` and historical routing logic. An old event must not disappear because a Spark state watermark expired.
7. Validate Silver/Gold uniqueness, historical work items, daily/MA recomputation and CDF cursor consistency.
8. Approve cutover, preserve original checkpoint for investigation and record old/new paths plus verification evidence.

## 11. Delta rollback and restore (`ops/rollback_restore.py`)

Prefer a **forward correction** for bounded wrong records. Delta `RESTORE` is reserved for reviewed incidents with an available known-good version.

1. Pause affected writers; identify table, incident, current version and dependent jobs.
2. Inspect `DESCRIBE HISTORY` and retention availability.
3. Dry-run impact analysis, including Silver CDF changes, Gold fact/daily/MA, cursors and checkpoint effects.
4. Obtain explicit operator approval for a single named table/version; record rollback-of-rollback plan.
5. Execute reviewed `RESTORE TABLE ... TO VERSION AS OF ...` only on the approved table.
6. Treat restore as a **new Delta commit** and reconcile any downstream CDF processing and Gold recomputation.
7. Validate DQ gates, unique keys, aggregates, MA values, versions and restart behavior.
8. Record evidence; do not run `VACUUM` during investigation.

**Warning:** Restoring Silver does not automatically restore Gold or streaming checkpoints. Do not manually advance/reset CDF cursors to conceal inconsistencies.

## 12. File ownership and interfaces

| File | Responsibility |
|---|---|
| `src/asx_index/ops.py` | Error classification, retry helpers, structured run/recovery metadata and historical work-item interface |
| `src/asx_index/tables.py` | Reusable idempotent Silver/Gold writes, bounded CDF processing and affected-range recomputation |
| `src/asx_index/parse.py` | Shared parsing and timestamp normalization, reused by replay |
| `src/asx_index/dq.py` | Typed DQ failures and correction-conflict validation; no bypass |
| `src/ingestion/intraday_index_ingest.py` | Phase 2 source retry and explicit replay |
| `ops/backfill_replay.py` | Separate operator-approved Historical Backfill with dry-run default |
| `ops/checkpoint_recovery.py` | Controlled checkpoint inspection/rebuild |
| `ops/rollback_restore.py` | Reviewed Delta history and restore/forward correction |
| `ops/quarantine_review.py` | Phase 4 remediation/revalidation of invalid/conflicting records |
| `notebooks/bronze_kafka_stream.py` | Restart-safe raw Kafka streaming |
| `notebooks/silver_events.py` | Watermark-independent `foreachBatch` + Silver `MERGE` and >24h routing |
| `notebooks/gold_star_schema.py` | CDF-driven Gold fact/daily with cursor controls |
| `notebooks/gold_streaming_aggregates.py` | MA5/MA20 correction-safe recomputation |
| `config/asx_index.json` | `streaming_lateness_minutes=30`, `automatic_late_processing_hours=24`, `historical_backfill_enabled=true` |
| `resources/asx_index.jobs.yml` | Dev-only retries, concurrency and separately invoked backfill job |
| `tests/unit/test_error_handling.py` | Error classes, retries, non-retryable failures |
| `tests/unit/test_recovery.py` | Replay plan, age override, work-item transitions and safety guards |
| `tests/integration/test_recovery_on_databricks.py` | Isolated restart, CDF failure, backfill and restore tests |
| `README.md` | Operator recovery runbooks and permissions |

**Architecture change control:** Any new permanent work-item table, new module or changed job topology must be approved and recorded in `docs/architecture.md` before implementation.

## 13. Implementation tasks (small, sequential, testable)

### EH1. Inventory failures and freeze recovery contracts

1. Inspect actual Phase 2–4 code, checkpoint paths, Silver `MERGE`, CDF cursor, DQ gate and historical-work-item implementation.
2. Confirm 30-minute classification, 24-hour automatic window and separate backfill are configured and correctly interpreted.
3. Verify ADR-001 Last Arrival Wins ordering by original Kafka offset within the single MVP partition, confirm the approved `ops.historical_work_items` contract, and review concurrency and execution-approval boundaries.

**Evidence:** Reviewed failure matrix and resource inventory.  
**Commit:** `docs: finalize late-aware recovery contracts`.

### EH2. Implement shared error classification and bounded retries

1. Add stable error codes, retryable classification and sanitized structured metadata.
2. Implement configurable 3-attempt Yahoo and 5-attempt transient Delta retry budgets with backoff/jitter.
3. Ensure permanent config/schema/DQ failures fail fast and original errors survive logging failures.
4. Test success after retry, exhaustion, non-retryable error and no secret leakage.

**Evidence:** Deterministic unit tests prove attempt counts and failure statuses.  
**Commit:** `feat: standardize ASX retries and error reporting`.

### EH3. Harden streaming restart and historical work-item safety

1. Inspect/restart Bronze and Silver with existing checkpoints.
2. Simulate interrupted `foreachBatch` between Silver, quarantine and historical work-item writes.
3. Verify deterministic IDs, idempotent `MERGE`, no duplicate work items and preserved >24-hour raw records.
4. Confirm no `.withWatermark()`-based Silver rejection is introduced.

**Evidence:** Restart tests preserve Silver uniqueness and historical routing.  
**Commit:** `feat: harden checkpoint restart and late-data routing`.

### EH4. Implement independent Historical Backfill

1. Build `ops/backfill_replay.py` with dry-run default, explicit approval, bounded UTC interval and source-coverage checks.
2. Support a queued historical work item and a manually selected interval.
3. Reuse Phase 3 validation, precedence and Silver `MERGE`, overriding only automatic age routing.
4. Recompute Gold fact, affected Sydney dates and MA5/MA20 following outputs.
5. Verify idempotent second execution, missing-history handling, audit trail and status transitions.

**Evidence:** Approved >24-hour replay updates Silver/Gold correctly; duplicate run changes no business outcome.  
**Commit:** `feat: add approved historical backfill independent of watermark`.

### EH5. Implement controlled checkpoint recovery

1. Build `ops/checkpoint_recovery.py` with inspect/dry-run mode and approval guard.
2. Validate correct Kafka/Delta source boundary and retained history.
3. Require new isolated checkpoint and prohibit destructive default reset.
4. Test invalid offset, missing source, unsafe reset rejection and isolated rebuild.

**Evidence:** Recovery cannot silently discard source progress or overwrite a shared checkpoint.  
**Commit:** `feat: add controlled checkpoint recovery`.

### EH6. Prove CDF and partial Gold-write recovery

1. Simulate failure after fact write, after daily/MA write, and before cursor update.
2. Re-read the affected consumer's uncommitted CDF version range and idempotently recompute **that consumer's target**; other consumers may advance independently.
3. Verify a corrected historical bar updates fact, daily and up to 19 following MA20 rows.
4. Test DQ gate failure and CDF retention gap without advancing cursor.

**Evidence:** Post-retry Gold values and commit-version cursor are correct.  
**Commit:** `test: verify correction-safe CDF and Gold recovery`.

### EH7. Implement reviewed Delta restore

1. Add read-only history and impact analysis by default.
2. Require table/version, writer pause and explicit approval before restore.
3. Test on disposable dev tables; reconcile CDF and dependent Gold outputs.
4. Record known-good versions and rollback-of-rollback procedure.

**Evidence:** A controlled restore yields correct reconciled outputs without unrelated changes.  
**Commit:** `feat: add reviewed Delta restore workflow`.

### EH8. Fault-injection integration, runbook and handoff

1. Run unit tests/lint and isolated Databricks recovery tests.
2. Inject Yahoo/Kafka failure, checkpoint restart, invalid data, >24-hour valid event, historical correction, partial Gold write and CDF gap.
3. Verify work-item lifecycle, DQ gate, Silver uniqueness, daily/MA recomputation, cursor and audit records.
4. Update README and architecture decisions, record actual run IDs/versions and commit.

**Evidence:** Reproducible incident-to-recovery walkthrough, including one approved historical backfill.  
**Commit:** `test: verify late-aware ASX recovery end to end`.

## 14. Testing strategy and commands

### Offline tests

```powershell
python -m pytest tests/unit/test_error_handling.py tests/unit/test_recovery.py tests/unit/test_late_arrivals.py -q
ruff check src/asx_index src/ingestion ops tests/unit
```

**Required cases**
- Exactly 30 minutes, just over 30 minutes, exactly 24 hours and just over 24 hours; source lag and clock skew.
- Valid >24-hour event remains in Bronze and has a historical work item; it is not quarantined merely for age.
- Explicit approved backfill bypasses age routing but not validation/precedence/DQ.
- Same-key identical replay is a no-op; higher original Kafka offset in the same partition updates Silver; lower-offset replay is ignored. Review only incomparable cross-partition ordering.
- Repeating the same historical interval twice does not duplicate Silver/Gold or double-count volume.
- Correction to bar `t` updates Gold daily and affected MA5/MA20 rows through the next 19 observations.
- Transient retry succeeds, budget exhausted, permanent failure fails fast.
- Partial Silver/work-item/quarantine write and partial Gold/CDF cursor write are safely retried.
- Missing source retention, invalid replay interval, unapproved execution, conflicting concurrent run and unsafe checkpoint reset are rejected.
- Delta restore dry-run cannot execute a destructive operation.

### Databricks integration (opt-in, dev only)

- Use isolated test tables, unique checkpoint paths and clearly labeled test records.
- Restart Bronze/Silver from unchanged checkpoints; verify no unexpected duplicate business keys.
- Replay a controlled >24-hour bar through the independent backfill path; inspect Silver CDF and Gold fact/daily/MA changes.
- Replay the same interval again and verify identical business results.
- Inject failure after Gold write but before cursor update; rerun safely.
- Verify a critical DQ gate still blocks publication until corrected.
- Simulate a CDF retention gap and a reviewed Delta restore on disposable tables.
- Record incident/test ID, source coverage, offsets, Delta versions, checkpoint paths, before/after values and cleanup.

**Blocked test policy:** Missing workspace, broker or retained source history is reported as a blocker, not a passing result.

## 15. Acceptance criteria / Definition of Done

- [ ] Failure taxonomy and bounded retry rules are documented and tested.
- [ ] Source retries use 3 total attempts and transient Delta retries use 5 total attempts, configurable and without infinite loops.
- [ ] Failures surface sanitized error context and a failed task status.
- [ ] Bronze and Silver restart safely from unchanged checkpoints.
- [ ] Silver remains watermark-independent and unique by (`symbol`, `bar_ts`) after replay.
- [ ] Valid >24-hour events are retained and routed to traceable historical work items, not rejected merely for age.
- [ ] Historical Backfill is a separate, operator-approved job with dry-run default and bounded interval.
- [ ] Backfill can process records of any age **when source history exists**, independent of the 30-minute/24-hour operational windows.
- [ ] Backfill uses the same Phase 3 parsing, DQ, correction precedence and Silver `MERGE` logic.
- [ ] Replaying the same interval twice does not duplicate Silver/Gold or double-count daily volume.
- [ ] Accepted historical corrections update Gold fact, affected Sydney daily aggregation and MA5/MA20 outputs.
- [ ] CDF cursor does not advance after partial target write or failed DQ gate; retry is idempotent.
- [ ] Missing CDF/source history is surfaced, not silently skipped or fabricated.
- [ ] Checkpoint recovery requires explicit approval and a new isolated checkpoint path.
- [ ] Delta restore is reviewed, version-specific and followed by downstream reconciliation.
- [ ] Concurrent replay/live processing cannot race unsafely on the same keys/cursors.
- [ ] Unit/lint and isolated Databricks fault-injection tests pass or blockers are recorded.
- [ ] No credentials, destructive checkpoint resets or unapproved architecture changes are committed.
- [ ] Recovery runbook, test evidence and Git commits reflect actual verified implementation.

**Completion gate:** Demonstrate at least one valid historical (>24-hour) replay from retained source data that correctly updates Silver and all affected Gold results, plus a repeated replay that leaves the same business outcome and an accurate CDF cursor.

## 16. Risks, decisions and Phase 6 handoff

| Risk / decision | Treatment | Owner |
|---|---|---|
| Yahoo/Kafka/Bronze retention | Verify coverage before replay; mark unavailable history `UNRECOVERABLE` rather than fabricate data | Phase 5 / Phase 6 |
| Historical work-item storage | Approve an existing Ops contract or document a new table in architecture first | Phase 3 / Phase 5 |
| Source correction authority | Use original Kafka source-offset Last Arrival Wins; never let an old replay overwrite newer accepted data | Phase 3 / Phase 5 |
| Live/replay concurrency | Use run locks and controlled cutover; serialize affected CDF consumers | Phase 5 / Phase 7 |
| Cross-table Delta atomicity | Each consumer advances only its own cursor after its target write and matching gate PASS; reconcile all consumers separately for `fully_published_version` | Phase 5 |
| Checkpoint incompatibility | Inspect, verify source coverage and rebuild in isolated path | Phase 5 |
| Delta restore creates new commit | Reconcile downstream CDF consumers and Gold outputs | Phase 5 |
| Incident and late-data alerts | Surface pending historical work, failures, replay results and delay distributions | Phase 6 |
| Dev job packaging | Define separate backfill Job without automatic destructive scheduling | Phase 7 |

### Handoff to Phase 6: Monitoring

Provide error codes, run/attempt statuses, checkpoint and offset references, CDF progress, historical work-item states, replay audit records, correction counts, unresolved source gaps and verified recovery scenarios. Phase 6 will monitor normal/late/historical arrival distributions, backlog age, replay success/failure, freshness and end-of-day reconciliation. A queued valid historical record is an **operational backlog**, not automatically a DQ violation.


## Architecture Decision Alignment (ADR-001 to ADR-005)

**Normative reference:** `docs/architecture-decisions.md`. Where an earlier planning sentence is ambiguous, the following decisions govern implementation and acceptance tests.

- **ADR-001:** Identical OHLCV is a no-op; changed OHLCV follows **Last Arrival Wins using the original Kafka offset within the same topic-partition**. Preserve topic/partition/offset in Silver. An older replay cannot overwrite a newer accepted source event; cross-partition same-key ordering requires explicit review.
- **ADR-002:** Gold consumers `gold_fact`, `gold_daily`, `gold_ma` each have an independent CDF commit-version cursor in `ops.watermarks`; each advances only after its own successful target write and matching DQ gate. Cross-table readiness is derived from all three, not one cursor.
- **ADR-003:** Historical Backfill is a **manual, unscheduled, dry-run-first, approval-controlled** Phase 5 job. Pause Silver and affected Gold writers, allow Bronze to continue, execute the bounded replay through shared transformations, verify, then resume existing checkpoints/cursors.
- **ADR-004:** Both normal updates and approved backfill call **one shared MA5/MA20 incremental recomputation function**, refreshing the corrected bar and up to 19 subsequent observed outputs for MA20.
- **ADR-005:** Ops table creation owners and logical schema contracts are fixed in the ADR document: Phase 3 `watermarks`, `historical_work_items`; Phase 4 `quarantine`, `dq_results`, `dq_gate_results`; Phase 5 `pipeline_runs`; Phase 6 `freshness_results`, `integrity_results`, `reconciliation_results`, `alerts`. Delta `MERGE`/conditional writes enforce idempotency; logical primary keys alone do not.

**Scope for Phase 5:** Implement manual pause/replay/verify/resume and create `pipeline_runs`.


---

**Sources:** Updated `docs/architecture.md` (30-minute classification, 24-hour automatic correction, watermark-independent Silver `MERGE`, controlled Historical Backfill), updated Phase 3 plan and Phase 1–4 capability plans.  
**Working discipline:** small task → code → test → update docs/status → Git commit. Architecture changes require explicit review before implementation.

### Gold consumer failure isolation and Yahoo override recovery

**Strict order per consumer:** fixed CDF range → deterministic job-scoped candidate → validate → gate PASS → own target MERGE → own cursor. `gold_fact`, `gold_daily`, `gold_ma` do **not** wait for all Gold targets before their own cursor advances. `fully_published_version` is the minimum committed version if all three are initialized and gated, otherwise `NOT_READY`. A crash after one target MERGE but before its cursor must replay idempotently.

**Yahoo backfill:** A new Kafka offset on re-published stale Yahoo data is not authoritative. Direct Yahoo backfill has no Kafka offset; require approved, bounded and auditable selected-key override with before/after values, operator, incident and stable replay identity. Pause Silver and affected Gold writers (Bronze continues), verify quiescence, run, validate and resume unchanged checkpoints/cursors. Test stale re-publish, approved override, and repeated override no-op.
