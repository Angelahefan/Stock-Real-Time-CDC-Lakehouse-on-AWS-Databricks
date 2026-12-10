# Architecture Decisions and Operational Data Contracts

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Status:** Agreed design decisions; implementation pending  
**Date:** 2026-12-07  
**Applies to:** `docs/architecture.md` and `docs/plans/phase-1-*.md` through `phase-7-*.md`  
**Environment:** `dev` only, Unity Catalog `asx_dev`

## 1. Purpose and precedence

This document records the five project decisions agreed after the Phase 1–7 consistency review, and freezes an initial **logical** schema contract for ten operational tables. It guides AI-assisted coding, code review and integration tests. It does **not** mean the tables or jobs already exist.

If an older architecture/phase plan still describes a conflicting behavior (notably rejecting bars solely because they exceed a 10-minute watermark, or requiring conflict review for every changed bar), **update that document before implementing the affected task**. Do not silently mix contradictory policies. The architecture remains Kafka → Bronze → Silver → Gold, on AWS Databricks, with `dev` only.

### Decisions at a glance

| ID | Decision | Owner | Acceptance evidence |
|---|---|---|---|
| ADR-001 | Silver uses **Last Arrival Wins** for changed OHLCV; identical values are no-op | Phase 3 | Replayed older source event cannot overwrite newer accepted event |
| ADR-002 | **Independent CDF cursor** per Gold consumer (`gold_fact`, `gold_daily`, `gold_ma`) | Phase 3 | Failure in MA does not advance MA cursor or corrupt fact/daily progress |
| ADR-003 | **Manual, approval-controlled Historical Backfill**, with affected writers paused | Phase 5 / Phase 7 | Backfill rerun is idempotent; checkpoint resumes correctly |
| ADR-004 | **One shared incremental recomputation function** for MA5/MA20, used by normal and backfill paths | Phase 3 | Late correction updates all affected MA outputs |
| ADR-005 | **Ten logical Ops tables** with stable keys, types, states, creation owners and idempotent writes | Phases 3–6 | Table-contract and replay tests pass |
| DEP-001 | **Serverless-only deployment** (2026-12-10): no job clusters; deployed streams are scheduled `available_now` micro-batches, not continuous | Phase 7 | `bundle deploy` succeeds; streams advance checkpoints on schedule |

## 2. ADR-001: Silver Last Arrival Wins

**Decision.** Silver is keyed by (`symbol`, `bar_ts`). If incoming OHLCV is identical to the accepted record, do nothing. If values differ, accept the **newer source-arrival event** and update Silver. The source event must carry a deterministic ordering identity so replaying older data cannot accidentally become the latest arrival.

### Ordering and replay semantics

- Producer uses the stable Kafka key `symbol|bar_ts`. With an unchanged topic partition configuration and Kafka's key partitioning, records for the same key normally go to the same partition; **verify this in integration tests**. Partition count/key-routing changes require an explicit migration policy.
- For events in the **same topic-partition**, use the Kafka `offset` as the primary accepted-event order. Preserve `topic`, `partition`, `offset`, `timestamp` and a deterministic payload fingerprint in Silver provenance.
- Incoming record with the same key and **lower or equal accepted offset** is a stale replay and must not overwrite an already accepted newer record. An identical payload is a no-op even if delivered again.
- If the same business key appears across **different partitions** or source streams, offsets cannot be compared. Do **not** silently pick the larger numeric offset. For this single-symbol MVP, treat such cases as an explicit conflict/repartition migration requiring a documented ordering rule before accepting the overwrite.
- Last Arrival Wins is based on the **original Kafka source order** for normal new events, not replay processing time. Bronze replay preserves the original offset. **Re-publishing old Yahoo data creates a new Kafka offset and must not automatically confer correction authority.** An approved Yahoo backfill has no original Kafka offset and uses a separate audited override for selected keys.
- This is a pragmatic business policy, **not** a guarantee that the last published Yahoo observation is market-authoritative.

**Silver implementation:** Checkpointed `foreachBatch`, deterministic intra-batch selection, and Delta `MERGE` by (`symbol`, `bar_ts`). Do not use `.withWatermark()` as the deduplication correctness mechanism. Store source provenance needed to compare incoming vs accepted records.

**Late data:** `<=30m` is normal; `>30m <=24h` is automatically processed; valid `>24h` data is retained in Bronze and referred to controlled Historical Backfill. An approved replay overrides age routing only, **not** the source-order guard or DQ validation.

**Tests:** same payload twice; newer offset with changed close; older offset replay after newer update; two records in one micro-batch; restart and replay; cross-partition same-key conflict; >24-hour approved replay. Assert one Silver row per business key and deterministic final values.

## 3. ADR-002: Independent Gold CDF cursors

Each consumer maintains its own `asx_dev.ops.watermarks` record:

- `gold_fact`
- `gold_daily`
- `gold_ma`

**Rule:** Each consumer reads a bounded range of Silver Delta CDF commit versions, performs idempotent target writes and advances **only its own** cursor after its required writes and matching quality gate succeed.

- Fact: `MERGE` by (`symbol`, `bar_ts`).
- Daily: recompute affected (`symbol`, Sydney trading date) groups and `MERGE` by that key.
- MA: recompute affected (`symbol`, `bar_ts`) output rows with sufficient preceding and following observations.
- If fact and daily succeed but MA fails, the fact/daily cursors may advance while `gold_ma` stays behind. This is an **eventually consistent** publication model. Do not claim cross-table atomic publication.
- If a downstream consumer requires all Gold outputs at the same version, derive a **readiness barrier** from the minimum successfully committed version across the three consumers and their gates; do not treat any single consumer cursor as a global publication guarantee.
- A crash after target write but before cursor update causes the same CDF range to be reprocessed. All target writes must therefore be idempotent.
- Track the actual **Delta commit version**, not Spark event-time watermark or wall-clock timestamp. CDF bootstrap and retention-gap recovery require explicit handling.
- Serialize overlapping executions of each consumer. Cursor updates must be conditional on the expected prior version, or protected by a single-writer lock, to avoid races and version regression.

**Tests:** independent cursor advancement, MA failure/retry, crash between target and cursor write, duplicate CDF range, retention gap, and readiness barrier while one consumer lags.

## 4. ADR-003: Manual Historical Backfill and writer coordination

**Normal path:** Valid bars through 24 hours are automatically processed by Silver `MERGE`. Valid older bars are preserved in Bronze and recorded as historical work items. They are not quarantined merely for age.

**Historical Backfill:** An operator reviews a bounded UTC interval or work item, runs `ops/backfill_replay.py` in **dry-run** mode, confirms source coverage, and explicitly approves execution. There is **no automatic schedule or alert-triggered real backfill**.

### Simplified single-symbol runbook

1. Record incident ID, selected UTC interval, operator approval, source availability and last-known-good versions/cursors.
2. Pause the **Silver writer** and affected Gold consumers; let Bronze continue appending raw Kafka data. Ensure jobs are actually stopped and no in-flight micro-batch/Gold write remains.
3. Acquire an execution guard (operator-controlled maintenance window plus a verifiable run lock/status) to prevent a second writer or overlapping backfill.
- Execute approved replay from retained Bronze where possible, otherwise Kafka/Yahoo within supported history. Bronze replay preserves original Kafka offsets. Yahoo backfill uses a **separately approved, audited selected-key override** (operator, incident, source, bounded interval, before/after, stable replay ID) because Yahoo records have no Kafka offset. Reuse Phase 3 parsing, DQ and Silver MERGE; override age routing, and only in approved Yahoo mode override the Kafka-offset precedence guard. Retries must be idempotent.
5. Process the resulting Silver changes through the relevant CDF consumers, recompute affected Gold fact/daily/MA, apply quality gates and verify cursors and uniqueness.
6. Mark historical work items `COMPLETED` **only after** Silver/Gold verification; unresolved source gaps remain `UNRECOVERABLE` or `FAILED` with reason.
7. Release the guard; resume Silver and Gold from their **existing checkpoints/cursors**, then check catch-up and operational metrics.

**No destructive defaults:** The tool is dry-run by default; never automatically delete a checkpoint, run unscoped Delta restore, or fabricate missing Yahoo bars. `--execute` requires explicit authorization and a bounded interval.

**Tests:** unapproved execution rejected; dry-run makes no writes; Bronze continues while Silver is paused; replay older accepted record does not reverse newer Silver values; repeated replay has identical business outcome; post-resume catch-up succeeds.

## 5. ADR-004: Shared MA incremental recomputation

Implement **one reusable function** in shared transformation code, invoked both for normal accepted Silver changes and approved Historical Backfill. Notebook and job entrypoints remain thin wrappers.

- Partition by `symbol`, order by UTC `bar_ts` (bar start).
- `MA5` = mean of the last **5 observed closes**, `MA20` = mean of the last **20 observed closes**, including the current bar.
- Output **one MA row per valid Silver bar**; MA5 is `NULL` until 5 observed closes and MA20 is `NULL` until 20. Never compute partial-window averages or fabricate missing bars. MA executes as **hourly CDF incremental batch**, not a continuous stateful stream.
- On an inserted or corrected bar, recompute the bar and up to the **next 19 observed output rows** for MA20 (next 4 for MA5), reading at least 19 preceding observed bars to establish context.
- For a changed historical bar, also handle any shifts in the sequence of observed bars caused by insertion, not just a changed close value.
- Upsert MA by (`symbol`, `bar_ts`) idempotently; use its independent CDF cursor and matching DQ gate.
- Do not rely on a 10-minute Spark watermark to decide whether historical MA corrections are permitted.

**Tests:** 4/5/19/20 observations, out-of-order arrival, inserted missing historical bar, corrected close, repeated replay, Sydney date boundary and MA consumer failure/retry.

## 6. ADR-005: Operational table conventions

### 6.1 Common rules

- All tables reside in `asx_dev.ops`; Delta `MERGE` enforces **logical** uniqueness. A declared primary key alone must not be assumed to enforce uniqueness.
- `TIMESTAMP` values are stored as UTC instants; Sydney trading dates use `DATE` derived with `Australia/Sydney`.
- `STRING` IDs are deterministic from the relevant stable business/event/check identity. Avoid random IDs for replay-sensitive records.
- Status values are controlled enums validated in code. Invalid transitions fail or are logged as rejected operations.
- Metrics are **replaced/upserted** for a stable evaluation ID, not incremented again on replay.
- Use `created_at` and `updated_at` where operationally useful; audit events/attempts are distinguishable from current state.
- **Creation owner** means the Phase that implements idempotent table creation/migration; Foundation documents contracts but does not pre-create all Ops tables.
- Schema changes must be reviewed, tested and documented before a phase modifies a shared table.

### 6.2 Table ownership overview

| Table | Logical key | Creation owner | Idempotent write |
|---|---|---|---|
| `watermarks` | `consumer_name` | Phase 3 | Conditional `MERGE`, monotonic version advancement |
| `historical_work_items` | `work_item_id` | Phase 3 | `MERGE`, controlled status transitions |
| `quarantine` | `quarantine_id` | Phase 4 | `MERGE` preserving original payload and review history |
| `dq_results` | `evaluation_id` | Phase 4 | `MERGE` replace metrics for same evaluation |
| `dq_gate_results` | `gate_id` | Phase 4 | `MERGE` by exact candidate/source-version identity |
| `pipeline_runs` | (`run_id`, `attempt_id`) | Phase 5 | `MERGE` attempt status; preserve failure history |
| `freshness_results` | `check_id` | Phase 6 | `MERGE` per check execution |
| `integrity_results` | `check_id` | Phase 6 | `MERGE` per check execution |
| `reconciliation_results` | `recon_id` | Phase 6 | `MERGE` per session/check attempt |
| `alerts` | `alert_id` | Phase 6 | `MERGE` alert lifecycle and occurrence count |
| `monitoring_metrics` | `metric_id` | Phase 6 | `MERGE` per (metric, check minute); persisted lateness/backlog aggregation |

**Amendment 2026-12-09 (Phase 6 audit M1, approved by Angela):** `ops.monitoring_metrics` is an addition to the original Ops inventory. The Phase 6 plan §3 required architecture review before adding a permanent Ops table; this table was added by the audit fix so the lateness/backlog numbers behind the alerts are persisted and queryable instead of computed and discarded (see §6.13).

**Architecture update required:** `historical_work_items` and `reconciliation_results` are additions to the original Ops inventory. Add them to `docs/architecture.md` before implementing their tables. Other fields below refine existing conceptual contracts.

### 6.3 `ops.watermarks` (Phase 3)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `consumer_name` | STRING | Yes | `gold_fact`, `gold_daily`, `gold_ma` |
| `last_committed_version` | BIGINT | Yes | Last fully applied Silver Delta CDF commit version |
| `updated_at` | TIMESTAMP | Yes | UTC update time |
| `run_id` | STRING | No | Last committing run |
| `status` | STRING | Yes | `INITIALIZED`, `RUNNING`, `COMMITTED`, `FAILED` |

**Write rule:** One row per consumer. Never decrease `last_committed_version`; advance only after successful target write and gate. A failed attempt must not overwrite a committed cursor with a misleading failed version. Use conditional update/locking to prevent stale writers.

### 6.4 `ops.historical_work_items` (Phase 3; executed by Phase 5)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `work_item_id` | STRING | Yes | Stable ID from Kafka source identity |
| `symbol` | STRING | Yes | `^AXJO` |
| `bar_ts` | TIMESTAMP | Yes | UTC bar start |
| `topic` | STRING | Yes | Kafka topic |
| `partition` | INT | Yes | Kafka partition |
| `offset` | BIGINT | Yes | Kafka offset |
| `detected_at` | TIMESTAMP | Yes | First detection UTC |
| `status` | STRING | Yes | `PENDING`, `APPROVED`, `RUNNING`, `COMPLETED`, `FAILED`, `UNRECOVERABLE` |
| `approved_by` | STRING | No | Approving operator identity |
| `replay_run_id` | STRING | No | Linked replay |
| `completed_at` | TIMESTAMP | No | UTC verified completion |
| `error_details` | STRING | No | Sanitized failure reason |

**Write rule:** Stable source-event ID prevents repeated detection from creating duplicate work items. Status transitions are validated; `COMPLETED` requires verified downstream Gold and cursor outcomes. An identical business bar republished at a new Kafka offset may have a distinct source work item; deduplicate business outcomes separately.

### 6.5 `ops.quarantine` (Phase 4)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `quarantine_id` | STRING | Yes | Deterministic source-record + rule-set identity |
| `topic` | STRING | No | Source topic |
| `partition` | INT | No | Source partition |
| `offset` | BIGINT | No | Source offset |
| `raw_value` | BINARY | Yes | Original payload, including malformed JSON |
| `failed_rules` | ARRAY<STRING> | Yes | Rule IDs |
| `error_details` | STRING | No | Sanitized diagnostics |
| `detected_at` | TIMESTAMP | Yes | UTC first detection |
| `status` | STRING | Yes | `NEW`, `REVIEWED`, `REPROCESSED`, `IGNORED` |
| `reprocessed_at` | TIMESTAMP | No | UTC reprocess time |

**Write rule:** `MERGE` by `quarantine_id`; do not overwrite original raw payload on retry. A valid >24-hour record is **not** quarantined merely for age.

### 6.6 `ops.dq_results` (Phase 4)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `evaluation_id` | STRING | Yes | Stable identity for dataset/batch/version/rule evaluation |
| `run_id` | STRING | Yes | Evaluation run |
| `dataset` | STRING | Yes | Table/candidate |
| `rule_name` | STRING | Yes | DQ rule |
| `evaluated_rows` | BIGINT | Yes | Evaluated records |
| `failed_rows` | BIGINT | Yes | Rule failures |
| `rejected_rows` | BIGINT | Yes | Distinct rejected records for evaluation scope |
| `evaluated_at` | TIMESTAMP | Yes | UTC evaluation time |
| `status` | STRING | Yes | `PASS`, `WARN`, `FAIL`, `ERROR` |

**Write rule:** `MERGE` by stable evaluation identity; replay replaces metrics, never double-adds counts. Distinguish total per-rule failures from distinct rejected rows.

### 6.7 `ops.dq_gate_results` (Phase 4)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `gate_id` | STRING | Yes | Deterministic consumer + source range + candidate identity |
| `consumer_name` | STRING | Yes | Gold consumer |
| `source_version_start` | BIGINT | Yes | First CDF version in candidate |
| `source_version_end` | BIGINT | Yes | Last CDF version in candidate |
| `candidate_id` | STRING | Yes | Immutable candidate identity/fingerprint |
| `status` | STRING | Yes | `PASS`, `FAIL`, `ERROR` |
| `evaluated_at` | TIMESTAMP | Yes | UTC evaluation time |
| `published_at` | TIMESTAMP | No | UTC target publication time |

**Write rule:** `MERGE` by `gate_id`; `PASS` is valid only for the exact candidate and version range. `FAIL`/`ERROR` block publication. Re-evaluate if candidate content changes.

### 6.8 `ops.pipeline_runs` (Phase 5)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `run_id` | STRING | Yes | Logical run |
| `attempt_id` | STRING | Yes | Distinct retry/attempt |
| `pipeline` | STRING | Yes | Pipeline name |
| `task` | STRING | Yes | Task name |
| `status` | STRING | Yes | `STARTED`, `RETRYING`, `SUCCEEDED`, `FAILED`, `RECOVERING`, `RECOVERED`, `SKIPPED` |
| `started_at` | TIMESTAMP | Yes | UTC start |
| `ended_at` | TIMESTAMP | No | UTC end |
| `rows_in` | BIGINT | No | Input count |
| `rows_out` | BIGINT | No | Output count |
| `rows_rejected` | BIGINT | No | Rejected count |
| `error_code` | STRING | No | Stable error classification |
| `error_message` | STRING | No | Sanitized summary |

**Write rule:** `MERGE` on (`run_id`, `attempt_id`); update state of one attempt, never merge distinct attempts into one. Preserve original failure details when later recovery succeeds under a separate attempt.

### 6.9 `ops.freshness_results` (Phase 6)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `check_id` | STRING | Yes | Stable identity for dataset/check execution |
| `dataset` | STRING | Yes | Silver/Gold table |
| `checked_at` | TIMESTAMP | Yes | UTC check time |
| `last_event_ts` | TIMESTAMP | No | Latest business event time |
| `lag_minutes` | DOUBLE | No | Event-time lag; null when no data |
| `sla_minutes` | INT | Yes | Configured target: Silver 5, Gold fact 120 |
| `status` | STRING | Yes | `FRESH`, `STALE`, `NO_DATA`, `NOT_APPLICABLE`, `ERROR` |

**Write rule:** `MERGE` by `check_id`. Never call no-data `FRESH`; respect Sydney market calendar and publication grace. Event-time and ingestion-time lag are different concepts; add `last_ingested_at` when implementing the full monitoring contract.

### 6.10 `ops.integrity_results` (Phase 6)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `check_id` | STRING | Yes | Stable check execution ID |
| `dataset` | STRING | Yes | Source/target |
| `topic` | STRING | No | Kafka topic if applicable |
| `partition` | INT | No | Kafka partition if applicable |
| `missing_offsets` | BIGINT | No | Missing-offset count for checked range |
| `duplicate_business_keys` | BIGINT | No | Duplicate key count |
| `checked_at` | TIMESTAMP | Yes | UTC check time |
| `status` | STRING | Yes | `PASS`, `FAIL`, `NOT_APPLICABLE`, `ERROR` |

**Write rule:** `MERGE` by `check_id`. Evaluate Kafka offsets per topic-partition and explicitly qualify retention/control-record ambiguity; don't infer a global offset gap.

### 6.11 `ops.reconciliation_results` (Phase 6)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `recon_id` | STRING | Yes | Stable identity for symbol/session/check attempt |
| `symbol` | STRING | Yes | `^AXJO` |
| `trading_date_sydney` | DATE | Yes | Local exchange date |
| `expected_count` | INT | Yes | Expected slots for verified session calendar |
| `actual_distinct_count` | INT | Yes | Distinct valid Silver slots |
| `missing_bar_ts` | ARRAY<TIMESTAMP> | Yes | Missing UTC bar starts |
| `replay_run_id` | STRING | No | Linked recovery attempt |
| `checked_at` | TIMESTAMP | Yes | UTC check time |
| `status` | STRING | Yes | `OK`, `BACKFILLED`, `GAP`, `NOT_APPLICABLE`, `ERROR` |

**Write rule:** `MERGE` by `recon_id`; use separate IDs for distinct check attempts or a documented versioning scheme. `BACKFILLED` requires successful post-replay recheck. Normal full session = 72 slots, not every weekday.

### 6.12 `ops.alerts` (Phase 6)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `alert_id` | STRING | Yes | Stable alert lifecycle ID |
| `dedup_key` | STRING | Yes | Type + entity + active incident/window |
| `alert_type` | STRING | Yes | Error/freshness/integrity/backlog/recovery category |
| `severity` | STRING | Yes | `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `first_seen_at` | TIMESTAMP | Yes | UTC first occurrence |
| `last_seen_at` | TIMESTAMP | Yes | UTC latest occurrence |
| `occurrence_count` | BIGINT | Yes | Number of distinct observed occurrences |
| `status` | STRING | Yes | `OPEN`, `ACKNOWLEDGED`, `RESOLVED` |

**Write rule:** `MERGE` by alert lifecycle ID; use a deterministic occurrence/check ID so retrying an alert evaluation does **not** increment `occurrence_count` twice. Proposed notification dedup window is 24 hours, independent of the 24-hour late-data processing window.

### 6.13 `ops.monitoring_metrics` (Phase 6; added by Phase 6 audit fix M1, approved 2026-12-09)

| Column | Type | Required | Meaning |
|---|---|---|---|
| `metric_id` | STRING | Yes | Stable ID per (metric, check minute) |
| `metric_name` | STRING | Yes | `arrival_normal`, `arrival_late_auto`, `arrival_historical_pending`, `arrival_duplicate_noop`, `arrival_correction_accepted`, `arrival_correction_conflict`, `delay_p50_minutes`, `delay_p95_minutes`, `delay_p99_minutes`, `delay_sample_count`, `backlog_open`, `backlog_oldest_pending_age_minutes` |
| `metric_value` | DOUBLE | No | NULL for percentile metrics with no sample yet |
| `checked_at` | TIMESTAMP | Yes | UTC evaluation time |
| `run_id` | STRING | No | Monitoring aggregation run |
| `details` | STRING | No | Sample/window description, e.g. sample count for percentiles |

**Write rule:** `MERGE` by `metric_id`; one row per (metric, check minute). Values are replaced on re-evaluation, never incremented, so a retried aggregation lands in the same state. The table persists the lateness/backlog aggregation that `evaluate_alerts` consumes, so the numbers behind an alert are queryable after the fact. It does not replace `ops.freshness_results`, `ops.integrity_results` or `ops.alerts`; it records the operational metrics of plan §4.4 that have no other approved home.

## 7. Cross-phase creation and dependency order

| Phase | Creates | Consumes / coordinates |
|---|---|---|
| **1 Foundation** | Configuration, canonical schema, tests, DAB skeleton; **no bulk Ops table creation** | Late policy: 30m / 24h / backfill enabled |
| **2 Ingestion** | Kafka producer/message contract | Source identity and stable key/partition assumptions |
| **3 Transformation** | `ops.watermarks`, `ops.historical_work_items`; Silver/Gold business tables | Last Arrival Wins, independent CDF cursors, shared MA recomputation |
| **4 Data Quality** | `ops.quarantine`, `ops.dq_results`, `ops.dq_gate_results` | Invalid vs late distinction, candidate gate |
| **5 Error Handling** | `ops.pipeline_runs`, backfill/recovery tools | Manual pause/replay/verify/resume, idempotent correction |
| **6 Monitoring** | `ops.freshness_results`, `ops.integrity_results`, `ops.reconciliation_results`, `ops.alerts`, `ops.monitoring_metrics` | Backlog, CDF progress, EOD, alerts |
| **7 Deployment** | Bundle-managed dev Jobs and CI/CD | Deploy backfill definition but **never auto-execute real replay** |

## 8. Minimum cross-phase integration tests

1. **Normal ingestion:** A real `^AXJO` bar reaches Kafka → Bronze → Silver → Gold; raw Kafka provenance is preserved.
2. **Duplicate:** Replaying identical OHLCV does not change Silver/Gold business row counts.
3. **Last Arrival Wins:** Newer accepted Kafka offset with changed OHLCV updates Silver; replay of older offset cannot reverse it.
4. **Late routing:** Exactly 30 minutes is normal; `>30m <=24h` automatically corrects; valid `>24h` creates a historical work item, not age-only quarantine.
5. **Manual backfill:** Unauthorized execution fails; dry-run makes no writes; approved replay of retained >24h source updates Silver/Gold and can be safely repeated.
6. **Independent cursors:** Fact/daily can commit while MA fails; MA resumes from its own cursor; global readiness remains pending until all required consumers catch up.
7. **MA recomputation:** Historical correction updates affected MA5/MA20 rows, including up to 19 subsequent observed bars.
8. **DQ gate:** Invalid candidate blocks dependent Gold publication and cursor advancement; corrected candidate can later pass.
9. **Recovery:** Pause/resume writers without deleting checkpoints; failure between Gold write and cursor update is recoverable.
10. **Monitoring:** Historical backlog, late arrivals, DQ failures, CDF progress and EOD reconciliation are distinct observable states.

## 9. Implementation review checklist

Before starting a phase, confirm:

- [ ] `docs/architecture.md` reflects these decisions, including the two added Ops tables.
- [ ] The affected Phase plan no longer mandates correction-conflict review for all changed bars when deterministic Last Arrival Wins applies.
- [ ] The affected Phase plan uses independent CDF cursors and the same MA recomputation logic.
- [ ] Historical Backfill is unscheduled, dry-run-first, manually approved and coordinated with Silver/Gold writers.
- [ ] Logical table keys and enum states are covered by unit tests; Delta `MERGE` enforces uniqueness.
- [ ] No code claims atomic multi-table commits or exactly-once transport without demonstrated safeguards.
- [ ] No job or test silently resets checkpoints, overwrites newer accepted data with stale replay, or bypasses DQ.

**Open implementation detail to resolve in Phase 3 T1:** Confirm stable Kafka key partition routing and the exact source-provenance fields stored in Silver. If the topic's partition mapping changes, document a deterministic migration ordering rule before relying on Last Arrival Wins across partitions.

---

**Change control:** These are agreed project design decisions, not evidence of completed implementation. Any future deviation requires updating this document, the affected architecture section, relevant phase plan, and tests before coding.

## 10. Additional binding decisions: DQ candidate, publication readiness, NULL volume and Job mapping

**DQ candidate / gate:** Each Gold consumer pins a Silver CDF version range, builds a deterministic **job-scoped DataFrame** (`candidate_id` identifies the exact input and contents; no permanent candidate table), validates it, writes a matching `PASS` to `ops.dq_gate_results`, then idempotently MERGEs **its own** Gold target and advances **its own** cursor. A FAIL/ERROR cannot publish. If stable reconstruction is impossible, persist an isolated staging snapshot. Crash after target write but before cursor update is recovered by repeating the same version range.

**Independent progress:** `gold_fact`, `gold_daily`, `gold_ma` may commit independently. Define `fully_published_version = min(last_committed_version)` only if all three consumers are initialized and their matching gates succeeded; otherwise `NOT_READY`. This is a readiness boundary, not an atomic multi-table publication.

**Daily volume:** Any contributing NULL volume makes the daily volume NULL; `volume_data_complete BOOLEAN=false`. Only all-present volume produces SUM and `true`; do not publish a daily row for zero bars.

**Backfill authority:** A new Kafka offset on an old Yahoo re-publish is not automatically authoritative. Use trusted ingestion-mode metadata to distinguish normal ingestion from source re-publish. Yahoo approved override is bounded, operator-authorized, auditable, and idempotent; it does not bypass DQ.

**Job mapping:** Seven planned distinct Databricks Job resource keys in `resources/asx_index.jobs.yml`: `asx_bronze_stream`, `asx_silver_stream`, `asx_gold_batch`, `asx_monitoring`, `asx_eod_reconciliation`, `asx_historical_backfill`, `asx_integration_test`. Gold batch contains three independently cursor-managed consumers; historical backfill has no schedule. These are planned keys, not claims of deployed resources.

## 11. Deployment amendment (2026-12-10): serverless-only workspace

Found by `databricks bundle deploy -t dev`, not by design review: the
workspace rejects any job cluster with "Only serverless compute is
supported in the workspace". The earlier classic-cluster design
(Spark 16.4.x-scala2.12, i3.xlarge, autoscale 1–2, Photon, cluster
policy) cannot deploy here. The deployment model is therefore:

- **No job clusters, no cluster policy.** `resources/asx_index.jobs.yml`
  defines no `job_clusters`; `resources/cluster_policy.json` is an
  unused artifact. Notebook tasks run on serverless by omitting
  cluster config; `spark_python_task` tasks need `environment_key`
  plus a job-level `environments` entry (`environment_version: "2"`).
- **Deployed streams are scheduled `available_now` micro-batches,
  not continuous.** Serverless does not support continuous triggers
  (observed 2026-12-09, `[INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED]`),
  so `asx_bronze_stream` and `asx_silver_stream` run every 5 minutes
  during the Sydney session (`0 0/5 10-16 ? * MON-FRI`,
  Australia/Sydney) with `mode: available_now`. Checkpoints persist
  across runs, so each run picks up where the last left off — the
  same behaviour as the manual notebook runs that verified the
  pipeline live on 2026-12-10. This changes the DEPLOYED trigger
  only; the medallion data flow (Kafka → Bronze → Silver → Gold),
  the business keys, the DQ gates and the CDF cursors are unchanged.
- **Quartz cron:** Databricks uses 6-field Quartz syntax, and one of
  day-of-month / day-of-week must be `?`. Hourly is `0 0 * ? * *`,
  weekday schedules use `? * MON-FRI` — a `*` in day-of-month plus
  a day-of-week value is rejected at deploy.
