# Phase 4 Capability Plan: Data Quality

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Architecture baseline:** `docs/architecture.md` (v3 with updated late-arrival strategy)  
**Dependencies:** Phase 1 Foundation, Phase 2 Ingestion, updated Phase 3 Transformation  
**Environment:** Databricks on AWS, Unity Catalog `asx_dev`, **dev only**  
**Status:** Planning complete; implementation and test results not yet verified  
**Delivery mapping:** Written during overall Planning Step 2; implemented mainly during Hardening Step 6, extending minimal MVP validation.

## 1. Objective

Implement a reusable, auditable data-quality layer for the `^AXJO` five-minute pipeline. Validate malformed and semantically invalid records, preserve raw provenance, quarantine invalid data or unresolved correction conflicts, record per-rule results, and prevent unapproved Gold publication.

**New architectural requirement:** Lateness is **not itself a data-quality defect**. Use the 30-minute threshold to classify normal vs late arrivals, automatically process valid records through 24 hours, and route valid older records to controlled Historical Backfill. Silver uses checkpointed `foreachBatch` + idempotent Delta `MERGE`, **not a Spark watermark for deduplication**. Historical replay uses the same DQ rules and can correct Silver/Gold regardless of age when approved and source history exists.

**Success:** Valid late data is never discarded merely for age; invalid/conflicting records are traceable in `asx_dev.ops.quarantine`; quality metrics are in `asx_dev.ops.dq_results`; a version-bound `ops.dq_gate_results` decision prevents critical failures from reaching Gold; retries and backfills remain idempotent.

## 2. Scope and non-goals

### In scope
- `Rule(name, condition, action)` with `quarantine`, `warn`, `fail` actions.
- Structural and semantic validation at Bronze → Silver, with Kafka provenance.
- Distinct **data validity**, **arrival classification**, **duplicate** and **correction-conflict** decisions.
- Quarantine of invalid payloads or unresolved source-correction conflicts; not valid old records by default.
- Idempotent DQ metrics and version-bound Gold publication gates.
- Dataset-level uniqueness, daily OHLC and MA5/MA20 correctness checks.
- Consistent validation for normal streaming, automatically corrected late arrivals and approved Historical Backfill.
- Unit, failure-path and isolated Databricks integration tests.

### Out of scope
- Producer/Kafka publishing (Phase 2), Silver/Gold core transformations and lateness routing (Phase 3).
- Operator-controlled Historical Backfill, checkpoint recovery and Delta restore (Phase 5).
- Late-arrival distributions, freshness alerts, Kafka integrity and EOD reconciliation (Phase 6).
- CI/CD and `prod` (Phase 7).

**Boundary:** Phase 4 owns the **quality decision**; Phase 3 owns the **arrival-age routing** and idempotent Silver/Gold writes. Phase 5 owns the **approved historical replay execution**. Do not implement three separate transformation paths.

## 3. Quality control flow

```mermaid
flowchart TD
  B[(Bronze raw Kafka)] --> P[Parse + structural/semantic rules]
  P -->|invalid| Q[(ops.quarantine)]
  P -->|valid| A{Arrival age / replay mode}
  A -->|<=24h normal stream| S[Silver foreachBatch MERGE]
  A -->|>24h normal stream| H[Durable historical work item]
  A -->|approved historical replay| S
  P -->|rule outcomes| R[(ops.dq_results)]
  S --> C[Silver/Gold candidate checks]
  C --> G[Version-bound DQ gate]
  G --> GR[(ops.dq_gate_results)]
  G -->|PASS| D[Publish Gold fact / daily / MA]
  G -->|FAIL or ERROR| X[Block dependent publication]
  H -->|Phase 5 approved replay + same rules| P
```

**Gate placement:** A check run after Gold is already committed cannot prevent that write. Use an explicit **prepare candidate → validate → publish** boundary (or equivalent pre-write validation) for each affected Gold target/source version. Gate only dependent bounded publishing tasks; do not place a blocking dependency after a never-ending streaming task. Document any changed job topology in `docs/architecture.md` first.

## 4. Rule engine contract

### 4.1 Proposed interface

```python
from dataclasses import dataclass
from typing import Literal

@dataclass(frozen=True)
class Rule:
    name: str
    condition: str  # controlled SQL boolean expression; True means valid
    action: Literal["quarantine", "warn", "fail"]
```

A null/unknown predicate is a failed rule unless null is explicitly allowed. Rule names and versions must be stable; never interpolate user-controlled SQL into expressions. Use a typed `DataQualityError` for critical failures.

| Action | Invalid row | Batch/task | Audit |
|---|---|---|---|
| `quarantine` | Retain raw payload/reasons in `ops.quarantine`, exclude from Silver | Continue with other valid rows if persistence succeeds | Rejected-row count |
| `warn` | Keep structurally valid row with warning | Continue | Warning count |
| `fail` | Preserve available evidence | Fail affected batch/gate; block dependent Gold publish | Failure and task status |

**Hard validation:** Malformed JSON, missing business key and unparseable `bar_ts` cannot be converted into valid Silver rows merely by marking a rule `warn`. Evaluate multiple failures per record, keep an array of failed rules and count unique rejected rows separately from total rule failures. If any `fail` action applies, fail the task after safely recording evidence.

### 4.2 Initial rule catalog

| Rule | Layer | Check | Default action |
|---|---|---|---|
| `required_fields` | Bronze → Silver | `symbol`, `bar_ts`, OHLC present/parseable | `quarantine` |
| `symbol_allowed` | Bronze → Silver | `symbol = '^AXJO'` | `quarantine` |
| `timestamp_aligned` | Bronze → Silver | UTC `bar_ts` aligned to five-minute bar start | `quarantine` |
| `ohlc_finite` | Bronze → Silver | Non-null finite numeric OHLC | `quarantine` |
| `ohlc_bounds` | Bronze → Silver | `high >= low` and `low <= open,close <= high` | `quarantine` |
| `volume_nonnegative` | Bronze → Silver | Volume null or nonnegative integer | `quarantine` |
| `correction_precedence` | Silver candidate | Changed same-key values follow ADR-001 original Kafka offset ordering; cross-partition ambiguity requires review | Apply newer same-partition offset; review only incomparable cross-partition ordering |
| `silver_unique_key` | Silver | One row per (`symbol`, `bar_ts`) | `fail` |
| `gold_fact_unique_key` | Gold candidate | One row per (`symbol`, `bar_ts`) | `fail` |
| `gold_daily_unique_key` | Gold candidate | One row per (`symbol`, Sydney trading date) | `fail` |
| `gold_daily_consistency` | Gold candidate | Daily first open/max high/min low/last close match accepted Silver bars | `fail` |
| `ma_consistency` | Gold candidate | MA5/MA20 match ordered 5/20 observed bars, including correction range | `fail` |
| `volume_missing` | Silver | Track null source volume; never silently replace with zero | `warn` |

**Not DQ rules:** `age > 30 minutes` and `age > 24 hours` are operational classifications, not invalidity checks. A valid >24-hour record remains in Bronze with a durable historical work item; it must not be sent to `ops.quarantine` solely for its age. Likewise, a duplicate identical bar is a no-op, not automatically an invalid event. Changed values in the single MVP partition follow Last Arrival Wins by original Kafka offset; only incomparable cross-partition ordering (if partitioning later changes) requires conflict review.

## 5. Late arrivals, corrections and replay

### 5.1 Required decision order

1. **Parse:** Preserve raw source identity (`topic`, `partition`, `offset`) and parse payload.
2. **Validate:** Evaluate required fields, OHLC bounds, timestamp alignment and volume rules, independent of age.
3. **Classify:** Phase 3 uses `processing/arrival_time_utc - bar_ts_utc` with documented source-publication lag:
   - `<=30 minutes`: normal.
   - `>30 minutes` and `<=24 hours`: automatically accepted if valid.
   - `>24 hours`: valid historical work item pending controlled replay.
4. **Resolve duplicate/correction:** Identical same-key payload is no-op; changed values use ADR-001 Last Arrival Wins within the same topic-partition; only incomparable source ordering requires conflict review.
5. **Write:** Eligible valid rows use Phase 3 Silver `MERGE`. Historical Backfill overrides **only age routing**. It must still enforce schema validation, ADR-001 Last Arrival Wins ordering by original Kafka offset within the same partition, DQ gates, and execution approval. Cross-partition ordering ambiguity requires review.
6. **Publish:** Accepted Silver inserts/updates propagate via CDF to Gold fact, affected Sydney trading days and affected MA5/MA20 output ranges, subject to matching quality gates.

### 5.2 Why the 10-minute watermark is not a rejection rule

- Do **not** add `.withWatermark("bar_ts", "10 minutes")` to Silver as a data acceptance or deduplication gate.
- Silver's cross-batch correctness comes from `foreachBatch` + idempotent Delta `MERGE` on (`symbol`, `bar_ts`).
- If a later stateful operator needs Spark event-time watermarking for state management, that state boundary does **not** prevent Historical Backfill from correcting Silver/Gold.
- `ops.watermarks` tracks Delta CDF commit versions, not event-time lateness.

### 5.3 Quality implications of Gold correction

- Fact correction must preserve a single business key and the approved OHLCV values.
- Daily aggregate must be recomputed for the affected Sydney trading date; volume must not be double-counted after replay.
- MA5 and MA20 must be recomputed from ordered observations, including up to 4 and 19 subsequent observed bars respectively after a corrected bar, with sufficient preceding history.
- The quality gate must check the **new candidate/version**, not reuse a `PASS` for an earlier Silver version.
- Each Gold consumer cursor advances **only after its own** candidate gate PASS and target write succeed; other consumers may lag. Retrying the same version range remains idempotent.

## 6. Operational table contracts

### 6.1 `asx_dev.ops.quarantine`

| Field | Purpose |
|---|---|
| `quarantine_id` | Deterministic identifier from source record and rule-set version |
| `source_layer` | Bronze, Silver or Gold candidate |
| `topic`, `partition`, `offset` | Kafka source identity when available |
| `raw_key`, `raw_value` | Preserve raw payload even when parsing fails |
| `symbol`, `bar_ts` | Parsed fields if available, nullable |
| `failed_rules`, `error_details` | Rule IDs and sanitized diagnostics |
| `rule_set_version`, `batch_id`, `run_id` | Reproducibility and retry context |
| `detected_at`, `status` | Detection and `NEW`/`REVIEWED`/`REPROCESSED`/`IGNORED` lifecycle |
| `reviewed_at`, `reprocessed_at` | Optional audit timestamps |

Use an idempotent upsert on `quarantine_id`. A replayed payload with a different Kafka offset may represent a distinct source record, so retain both source identity and a business-key/payload fingerprint for analysis.

**Explicit exclusion:** Valid records >24 hours old belong to the Phase 3/5 historical-work-item contract, not `ops.quarantine` by default. The historical-work-item table/contract must be architecture-approved before implementation; do not invent a new permanent Ops table silently.

### 6.2 `asx_dev.ops.dq_results`

Recommended fields: `evaluation_id`, `run_id`, `pipeline`, `task`, `dataset`, `batch_id`, `source_version`, `rule_name`, `rule_set_version`, `action`, `evaluated_rows`, `failed_rows`, `warned_rows`, `rejected_rows`, `status`, `evaluated_at`, `details`.

Use deterministic evaluation IDs for retry-safe writes. Record passing checks with zero failures. Count distinct rejected records separately from total per-rule failures. Record age-classification metrics as operational metadata where useful, but do not inflate DQ failures for valid late records.

### 6.3 `asx_dev.ops.dq_gate_results`

Recommended fields: `gate_id`, `run_id`, `target_dataset`, `source_version_start`, `source_version_end`, `candidate_id`, `rule_set_version`, `status` (`PASS`, `FAIL`, `ERROR`), `failed_critical_rules`, `evaluated_at`, `published_at`, `details`.

Bind the decision to the exact Silver CDF version range and Gold candidate. `FAIL` and `ERROR` both block dependent publication. A past `PASS` never authorizes a newly corrected candidate.

## 7. Failure, retry and publication guarantees

1. Parse and evaluate quality rules deterministically in Silver `foreachBatch`.
2. Persist rejected records and DQ metrics with deterministic IDs; write eligible valid rows through the shared Silver `MERGE`.
3. Recognize that quarantine, metrics, historical work items and Silver are **separate Delta transactions**. Design retry-safe write ordering and test partial failures; do not claim atomic cross-table commits.
4. For a `fail` rule, preserve evidence and raise `DataQualityError`; never catch it and report task success.
5. For Gold, prepare a bounded candidate, validate uniqueness/aggregates/MA, persist a version-bound gate decision, then publish only if it passes.
6. If a target write succeeds but the CDF cursor update fails, replay the same version range safely; never advance the cursor before required writes/gates complete.
7. Reviewed quarantined records re-enter the same parse/DQ/Silver path. Explicit Historical Backfill also reuses the same rules but does not requeue old records indefinitely.
8. Do not delete checkpoints or relax validation to make a failing test pass.

**Threshold policy:** If the project later adds rejection-rate escalation, make it configurable and independently approved. Do not assume 30 minutes or 24 hours is a DQ failure threshold.

## 8. Files and interfaces

| File | Responsibility |
|---|---|
| `src/asx_index/dq.py` | `Rule`, evaluation, action precedence, `DataQualityError`, quality metrics |
| `src/asx_index/parse.py` | Structural parsing and source provenance |
| `src/asx_index/tables.py` | Shared Silver `MERGE`, Gold candidate and publish boundaries |
| `src/asx_index/ops.py` | Idempotent quarantine, DQ result, gate result and historical-work-item interfaces |
| `notebooks/silver_events.py` | Invoke shared validation before Silver write; age routing stays in Phase 3 |
| `notebooks/gold_star_schema.py` | Validate candidate and publish only approved fact/daily output |
| `notebooks/gold_streaming_aggregates.py` | Validate corrected MA candidate ranges |
| `ops/dq_gate.py` | Thin version-bound gate entrypoint; fail dependent task on critical checks |
| `ops/quarantine_review.py` | Audited remediation/revalidation of invalid/conflicting rows |
| `ops/backfill_replay.py` | Phase 5 operator-approved replay; reuses DQ and Silver logic |
| `config/asx_index.json` | 30-minute classification, 24-hour automatic window and backfill-enabled flag |
| `tests/unit/test_dq.py` | Rule actions, null behavior, age-vs-validity and precedence |
| `tests/unit/test_dq_gate.py` | Version-bound gate decisions and negative paths |
| `tests/unit/test_late_arrivals.py` | Shared boundary/replay fixtures with Phase 3 |
| `tests/integration/test_data_quality_on_databricks.py` | Isolated Delta idempotency and gate tests |
| `resources/asx_index.jobs.yml` | Prepare → gate → publish dependencies; dev only |
| `sql/monitoring.sql` | Read-only DQ and quarantine inspection queries |

**Shared-code rule:** Keep business logic in `src/asx_index/`; Databricks notebooks and `ops/*.py` are thin entrypoints. New permanent tables/modules or changed task topology require architecture review first.

## 9. Implementation tasks (small, sequential, testable)

### DQ1. Confirm quality contracts and new late-arrival boundaries

1. Inspect actual Phase 3 Silver schema, `foreachBatch`, source provenance, historical-work-item contract and CDF cursor.
2. Freeze rule names/versions and mandatory structural checks; confirm Last Arrival Wins by original Kafka offset and reserve conflict review for incomparable cross-partition ordering.
3. Document that age >24 hours is **historical routing**, not quarantine, and confirm the Gold pre-publication gate boundary.

**Evidence:** Approved rule catalog, late-vs-invalid decision matrix and gate design.  
**Commit:** `docs: align ASX quality contracts with late-arrival strategy`.

### DQ2. Implement reusable rule evaluator

1. Add `Rule`, action validation and `DataQualityError` in `src/asx_index/dq.py`.
2. Evaluate multiple rules per record without multiplying business rows.
3. Return valid, quarantined and warned sets plus deterministic metrics.
4. Test `quarantine`, `warn`, `fail`, null conditions and multiple-rule precedence.

**Evidence:** Unit tests prove all three actions and hard-validation behavior.  
**Commit:** `feat: implement ASX data-quality rule engine`.

### DQ3. Implement idempotent quarantine and conflict records

1. Create/verify `asx_dev.ops.quarantine` with raw provenance and deterministic IDs.
2. Quarantine malformed/invalid records and unresolved correction conflicts.
3. Verify valid >24-hour events instead produce historical work items through Phase 3, **not quarantine**.
4. Test repeated micro-batches and interrupted writes.

**Evidence:** Invalid replay produces one retry-safe quarantine record; valid old event remains in historical workflow.  
**Commit:** `feat: persist invalid ASX events and correction conflicts`.

### DQ4. Integrate DQ metrics with Silver

1. Create/verify `asx_dev.ops.dq_results` and idempotent writer.
2. Call the rule engine from shared Phase 3 Silver processing.
3. Record valid, rejected and warning counts; do not count operational lateness as invalidity.
4. Test mixed normal, late-automatic, historical-pending and malformed events.
5. Simulate partial failure between Silver, metrics, quarantine and historical work-item writes.

**Evidence:** Reconciled counts, correct age routing and visible `DataQualityError` failures.  
**Commit:** `feat: integrate quality metrics with late-aware Silver`.

### DQ5. Add dataset-level and correction-aware checks

1. Validate Silver/Gold fact/MA unique (`symbol`, `bar_ts`) keys and daily unique Sydney dates.
2. Verify daily first open/last close, high/low and nullable-volume policy against accepted Silver bars.
3. Verify MA5/MA20 ordered-observation calculations and warm-up rules.
4. Inject a corrected historical bar and confirm affected daily/MA candidates are revalidated.

**Evidence:** Invalid aggregates and duplicate keys fail; corrected valid outputs pass.  
**Commit:** `feat: validate corrected ASX Silver and Gold datasets`.

### DQ6. Implement version-bound Gold publication gate

1. Create/verify `asx_dev.ops.dq_gate_results`.
2. Implement `ops/dq_gate.py` for exact Silver CDF version/candidate range.
3. Wire prepare → gate → publish dependencies for fact/daily/MA; block on `FAIL` or `ERROR`.
4. Ensure a previously passed candidate does not authorize a newly corrected candidate.
5. Simulate failure before/after Gold write and verify cursor advancement remains safe.

**Evidence:** Critical gate failure prevents dependent publication and cursor advance; clean corrected candidate publishes once.  
**Commit:** `feat: enforce version-bound ASX Gold quality gate`.

### DQ7. Implement quarantine review and backfill revalidation

1. Add/extend `ops/quarantine_review.py` with audited selection, dry-run and status updates.
2. Revalidate remediated invalid records and cross-partition ordering conflicts through shared parsing/rules and Silver `MERGE`; ordinary changed-value updates within the same partition follow ADR-001 automatically.
3. Confirm Phase 5 approved Historical Backfill of valid >24-hour records uses the same DQ rules **without** being automatically quarantined or requeued due to age.
4. Test repeated replay, invalid retry, approved correction and downstream Gold gate.

**Evidence:** Corrected records enter Silver once; Gold is updated only after matching gate passes.  
**Commit:** `feat: support audited DQ revalidation during replay`.

### DQ8. Integration tests, documentation and handoff

1. Run offline tests and lint.
2. In isolated Databricks resources, test malformed data, valid >24-hour historical event, automatic late correction, higher-offset changed-value update, cross-partition ordering conflict, Gold gate failure and approved backfill.
3. Verify Ops records, unique Silver/Gold keys, corrected daily/MA values and CDF cursor.
4. Record actual results, run IDs, versions and blockers; update README and architecture decisions.

**Evidence:** Clean-path and negative-path integration report; no valid old data lost or misclassified as DQ failure.  
**Commit:** `test: verify late-aware ASX quality gates and replay`.

## 10. Testing strategy

### Local unit tests

```powershell
python -m pytest tests/unit/test_dq.py tests/unit/test_dq_gate.py tests/unit/test_late_arrivals.py -q
ruff check src/asx_index ops tests/unit
```

**Required cases:**
- Valid bar, null volume, malformed JSON, missing key, invalid OHLC, negative volume, misaligned timestamp.
- Exactly 30 minutes; just over 30 minutes; exactly 24 hours; just over 24 hours; source lag and clock skew.
- Valid >24-hour event remains in Bronze/historical workflow, not DQ quarantine.
- Same-key identical replay; higher-offset changed value accepted; lower-offset replay ignored; incomparable cross-partition ordering flagged for review.
- Warn/quarantine/fail precedence, multiple violations and null predicate.
- Repeated quarantine/metrics/gate writes and partial failure/retry.
- Incorrect daily aggregate or MA result; corrected historical bar requiring following MA recomputation.
- Old gate `PASS` cannot authorize new CDF version; `FAIL`/`ERROR` blocks Gold.
- Approved Historical Backfill overrides age routing only, not DQ, precedence or gate requirements.

### Databricks integration (opt-in, dev only)

- Use isolated test tables and unique checkpoints; never reset live checkpoints.
- Verify raw provenance and idempotent quarantine/metrics/gate results.
- Inject a valid >24-hour event; verify historical work item and no age-only quarantine.
- Execute approved historical replay via Phase 5 interface; verify Silver `MERGE`, CDF and corrected Gold outputs.
- Fail a critical gate and confirm dependent Gold write does not run and cursor remains unchanged.
- Correct the input, rerun and verify one correct business outcome.
- Record workspace, job/run ID, Delta versions, expected/actual counts and cleanup. Missing infrastructure is a **blocker**, not a pass.

## 11. Acceptance criteria / Definition of Done

- [ ] `Rule` supports `quarantine`, `warn`, `fail`, with tested null and precedence semantics.
- [ ] Mandatory structural failures cannot be downgraded to valid Silver rows.
- [ ] Invalid/conflicting records retain raw Kafka provenance and deterministic quarantine IDs.
- [ ] Valid records older than 24 hours are **not quarantined solely for age**.
- [ ] 30-minute classification and 24-hour automatic window are treated as operational routing, not Spark watermark/DQ cutoffs.
- [ ] Silver remains watermark-independent and unique by (`symbol`, `bar_ts`) across retries and replay.
- [ ] Identical duplicates are no-ops; changed values use ADR-001 source-offset ordering, with review only for incomparable partitions.
- [ ] DQ metrics distinguish failed rules, unique rejected rows, warnings and valid late arrivals.
- [ ] Passing evaluations are recorded; missing evaluations are not treated as passes.
- [ ] Gold fact/daily/MA checks detect duplicate keys and incorrect calculations after historical corrections.
- [ ] Gate results are bound to exact CDF source/candidate versions and distinguish `PASS`, `FAIL`, `ERROR`.
- [ ] Failed/errored gate blocks dependent Gold publication and premature CDF cursor advance.
- [ ] Approved Historical Backfill reuses the same validation, Silver `MERGE` and Gold gate without age-only rejection.
- [ ] Retry/crash scenarios across quarantine, metrics, historical work items and Gold are idempotent.
- [ ] Unit tests/lint and isolated Databricks integration tests pass, or blockers are explicitly recorded.
- [ ] No credentials, unsafe checkpoint resets or unapproved architecture changes are committed.
- [ ] Evidence, docs and Git commits reflect verified implementation.

**Completion gate:** Demonstrate both a blocked critical Gold publish and a successful corrected publish, plus a valid >24-hour record that remains recoverable through approved Historical Backfill rather than being quarantined merely for age.

## 12. Risks, decisions and Phase 5 handoff

| Risk / decision | Required treatment | Owner |
|---|---|---|
| Quality vs lateness | Keep validity checks independent of 30-minute/24-hour routing | Phase 3 / Phase 4 |
| Historical work-item contract | Approve durable Ops storage without silently adding tables | Phase 3 / Phase 5 |
| Source-correction order | Apply ADR-001 Last Arrival Wins using the original Kafka offset in the single MVP partition; review only incomparable cross-partition ordering | Phase 3 / Phase 4 |
| Cross-table non-atomicity | Retry-safe writes and deterministic IDs; no false atomicity claim | Phase 4 |
| Strict Gold gating | Prepare/validate/publish before writes, not post-write check | Phase 4 |
| Historical recomputation | Revalidate affected daily and up to 19 following MA20 output bars | Phase 3 / Phase 4 |
| DQ escalation thresholds | Configurable and approved; do not reuse age thresholds | Phase 4 |
| Recovery, replay and rollback | Separate operator-approved workflows with same DQ rules | Phase 5 |
| Late-data metrics and alerts | Track operational delay/backlog separately from DQ failures | Phase 6 |
| Dev CI/CD | Run quality unit/integration checks and gate tasks in dev-only jobs | Phase 7 |

### Handoff to Phase 5: Error Handling

Provide the `DataQualityError` contract, deterministic quarantine/metric/gate IDs, correction-conflict policy, version-bound publication gate, non-atomic write retry ordering and tested historical replay validation interface. Phase 5 implements operator-approved backfill, checkpoint recovery and Delta restore while preserving these quality guarantees.


## Architecture Decision Alignment (ADR-001 to ADR-005)

**Normative reference:** `docs/architecture-decisions.md`. Where an earlier planning sentence is ambiguous, the following decisions govern implementation and acceptance tests.

- **ADR-001:** Identical OHLCV is a no-op; changed OHLCV follows **Last Arrival Wins using the original Kafka offset within the same topic-partition**. Preserve topic/partition/offset in Silver. An older replay cannot overwrite a newer accepted source event; cross-partition same-key ordering requires explicit review.
- **ADR-002:** Gold consumers `gold_fact`, `gold_daily`, `gold_ma` each have an independent CDF commit-version cursor in `ops.watermarks`; each advances only after its own successful target write and matching DQ gate. Cross-table readiness is derived from all three, not one cursor.
- **ADR-003:** Historical Backfill is a **manual, unscheduled, dry-run-first, approval-controlled** Phase 5 job. Pause Silver and affected Gold writers, allow Bronze to continue, execute the bounded replay through shared transformations, verify, then resume existing checkpoints/cursors.
- **ADR-004:** Both normal updates and approved backfill call **one shared MA5/MA20 incremental recomputation function**, refreshing the corrected bar and up to 19 subsequent observed outputs for MA20.
- **ADR-005:** Ops table creation owners and logical schema contracts are fixed in the ADR document: Phase 3 `watermarks`, `historical_work_items`; Phase 4 `quarantine`, `dq_results`, `dq_gate_results`; Phase 5 `pipeline_runs`; Phase 6 `freshness_results`, `integrity_results`, `reconciliation_results`, `alerts`. Delta `MERGE`/conditional writes enforce idempotency; logical primary keys alone do not.

**Scope for Phase 4:** Validate DQ and version-bound gates without treating valid historical age as an error.


---

**Sources:** Updated `docs/architecture.md` (late-arrival strategy amendment), updated Phase 1/3/5 plans, and original Phase 4 quality-gate design.  
**Development discipline:** small task → code → test → update docs/status → Git commit. Architecture changes require explicit review before implementation.

### Gold candidate storage and strict pre-write gate

A Candidate is a **deterministic job-scoped DataFrame** pinned to a Silver Delta/CDF version range, **not a new permanent candidate table**. Record `candidate_id` in `ops.dq_gate_results`. If stable recomputation cannot be guaranteed, persist an isolated staging snapshot. For each `gold_fact`, `gold_daily`, `gold_ma`: **Candidate → Validate → Gate PASS → Gold MERGE → that consumer's cursor**. Gate FAIL/ERROR blocks its target write. Fact/daily success does not wait for MA success. Test that Gold remains unchanged on gate failure and that a crash between Gold write and cursor update is retry-safe. Daily candidate validation enforces `volume_data_complete` and NULL volume on any missing contributing value; MA candidate validation enforces NULL warm-up rows.
