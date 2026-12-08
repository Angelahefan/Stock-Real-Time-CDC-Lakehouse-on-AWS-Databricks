# Phase 3 Capability Plan: Transformation (Kafka → Bronze → Silver → Gold)

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Architecture baseline:** `docs/architecture.md` (v3 with late-arrival strategy amendment)  
**Prerequisites:** `docs/plans/phase-1-foundation.md`, `docs/plans/phase-2-ingestion.md`  
**Environment:** Databricks on AWS, Unity Catalog `asx_dev`, **dev only**  
**Status:** Development plan; implementation and tests are not claimed complete  
**Delivery mapping:** Prepared in overall Planning Step 2; MVP work in Step 4, with hardening later.

## 1. Objective

Implement the medallion transformation pipeline for the ASX 200 index (`^AXJO`) 5-minute OHLCV stream:

1. **Bronze:** Persist Kafka records and provenance as raw Delta data with a durable streaming checkpoint.
2. **Silver:** Parse and validate records; maintain one authoritative bar per (`symbol`, `bar_ts`) using **checkpointed `foreachBatch` + idempotent Delta `MERGE`**, without Spark Watermark-based deduplication.
3. **Gold:** Incrementally maintain the fact, Sydney trading-day aggregate, index/date dimensions and MA5/MA20, including corrections to prior bars.
4. **Late arrivals:** Apply a **30-minute operational classification**, a **24-hour automatic correction window**, and a **separate controlled Historical Backfill** for older records.
5. **Reliability:** Use Delta CDF commit-version cursors, quality gates, reproducible tests and restart/replay-safe writes.

**Outcome:** Kafka events reach queryable Gold tables. Replays and late corrections do not create duplicate business keys or incorrect moving averages. The plan does not claim exactly-once transport or that all components are already deployed.

## 2. Scope and non-goals

### In scope
- Structured Streaming Kafka → Bronze and Bronze → Silver.
- Bronze raw Kafka metadata, payload and checkpoint.
- Silver parsing, row-level validation, deterministic intra-batch conflict handling and cross-batch `MERGE`.
- Late-arrival classification, automatic processing through 24 hours, and routing older valid events to controlled Historical Backfill.
- Silver CDF and version-based incremental Gold fact/daily/MA updates.
- Correction-safe recomputation of affected daily and MA results.
- Unit, replay, failure and isolated Databricks integration tests.

### Out of scope
- Yahoo Finance producer and Kafka publishing (Phase 2).
- Full quarantine review, quality gate rule engine and operational alerts (Phase 4/6); this phase establishes their minimal interfaces.
- Operator tooling for historical backfill execution, checkpoint recovery and Delta restore (Phase 5); this phase specifies and tests the transformation contract those tools will invoke.
- GitHub Actions, production environments, Terraform, Airflow, Postgres, Debezium and DLT.

**Compatibility rule:** Preserve the existing repo layout, table names and shared `src/` logic. Do not silently replace a working ingestion draft or reset shared checkpoints.

## 3. Architecture and processing modes

```mermaid
flowchart TD
  K[(Kafka: asx_index_5m)] --> B[(Bronze: raw Kafka records)]
  B --> C[Parse, validate and classify arrival]
  C -->|valid; <=24h| S[Silver foreachBatch + MERGE]
  C -->|valid; >24h| H[Historical backfill queue / work item]
  C -->|invalid or unresolved correction| Q[(ops.quarantine)]
  H -->|approved replay via same validation/MERGE| S
  S -->|Delta CDF versions| F[Gold fact MERGE]
  S -->|affected Sydney dates| D[Gold daily recompute]
  S -->|affected bar ranges| M[Gold MA5 / MA20 recompute]
  F --> W[(ops.watermarks)]
  D --> W
  M --> W
```

| Segment | Processing mode | Planned cadence / progress |
|---|---|---|
| Kafka → Bronze | Structured Streaming append | ~30-second micro-batch; dedicated checkpoint |
| Bronze → Silver | Structured Streaming `foreachBatch` | ~1-minute micro-batch; dedicated checkpoint; idempotent `MERGE` |
| Silver → Gold fact/daily | Incremental batch using CDF | Hourly; committed Delta version cursor |
| Silver → Gold MA | **CDF incremental batch** | Hourly; ordered 5/20-observation calculation, independent `gold_ma` cursor |
| Historical Backfill | Separate, approved bounded job | On demand; does not depend on Spark event-time watermark |

**MA execution decision (fixed):** Retain `notebooks/gold_streaming_aggregates.py` as a legacy filename, but execute it as **hourly CDF incremental batch**, with independent `gold_ma` cursor and one shared recomputation function for normal updates and backfill. It is not a continuously running stateful MA stream.

## 4. Canonical data contracts

### 4.1 Kafka and Bronze

**Topic:** `asx_index_5m`. **Key:** `symbol|bar_ts` where `bar_ts` is a UTC 5-minute bar-start timestamp. **Value:** JSON containing `symbol`, `bar_ts`, `open`, `high`, `low`, `close`, `volume`.

**Table:** `asx_dev.bronze.kafka_asx_index`

| Column | Type | Notes |
|---|---|---|
| `key`, `value` | BINARY | Original Kafka payload; never discard malformed JSON here |
| `topic` | STRING | Kafka topic |
| `partition` | INT | Kafka partition |
| `offset` | BIGINT | Kafka offset |
| `timestamp` | TIMESTAMP | Kafka record timestamp |
| `timestampType` | INT | Kafka timestamp type if available |
| `ingested_at` | TIMESTAMP | Bronze ingestion time |

(`topic`, `partition`, `offset`) identifies a Kafka record, **not** the Silver business key. Retain Bronze records regardless of business age so they remain available for replay, subject to explicit Delta retention.

### 4.2 Silver

**Table:** `asx_dev.silver.asx_index_5m`  
**Business key:** (`symbol`, `bar_ts`)  
**Core fields:** `symbol STRING`, `bar_ts TIMESTAMP` (UTC), `open DOUBLE`, `high DOUBLE`, `low DOUBLE`, `close DOUBLE`, `volume BIGINT NULL`, `ingested_at TIMESTAMP`, and agreed source-provenance columns.

- Required fields: `symbol`, `bar_ts`, OHLC. Validate finite OHLC, `high >= low`, `low <= open/close <= high`, and 5-minute alignment.
- Preserve missing index volume as `NULL`, never replace with 0.
- Compute Sydney trading date from `Australia/Sydney`, not from the UTC calendar date.
- Parse errors, invalid OHLC and unresolved source-correction conflicts are quarantined with raw provenance.
- Same key + same values: no-op duplicate.
- Same key + changed values: **Last Arrival Wins** using the original Kafka topic-partition offset ordering (ADR-001); stale replay cannot overwrite a newer accepted event. Cross-partition same-key events require review because offsets are incomparable.
- Deduplicate within a micro-batch deterministically, then `MERGE` by business key across all batches. **Do not use `.withWatermark()` as the Silver deduplication boundary.**

### 4.3 Gold

| Table | Grain | Required behavior |
|---|---|---|
| `asx_dev.gold.fact_asx_index_5m` | (`symbol`, `bar_ts`) | Idempotent CDF-driven `MERGE` of accepted Silver inserts/updates |
| `asx_dev.gold.agg_daily_asx_index` | (`symbol`, Sydney trading date) | First open, max high, min low, last close, documented nullable-volume aggregation; recompute affected dates |
| `asx_dev.gold.agg_asx_index_5m_ma` | (`symbol`, `bar_ts`) | MA5/MA20 over ordered observed close values; correction-safe recomputation |
| `asx_dev.gold.dim_index` | Symbol | One `^AXJO` dimension row |
| `asx_dev.gold.dim_date` | Calendar date | 2020–2030 calendar dimension |

**MA rule:** Emit one row per valid Silver bar. MA5 is `NULL` with fewer than 5 observations and MA20 is `NULL` with fewer than 20; never use partial averages. Missing intervals are not filled with fabricated prices. A corrected bar can affect the MA5 output at that bar and next 4 observed bars, and MA20 at that bar and next 19 observed bars. Recompute with sufficient preceding history.

**Daily volume:** If **any** contributing bar volume is `NULL`, daily volume is `NULL` and `volume_data_complete BOOLEAN=false`; otherwise daily volume is SUM and `volume_data_complete=true`. No daily row is generated for zero bars.

## 5. Late-arriving data strategy (approved architecture amendment)

### 5.1 Classification and routing

| Operational age | Normal stream action | Gold effect |
|---|---|---|
| `<= 30 minutes` | Validate and `MERGE` into Silver | Incremental Gold update if Silver changes |
| `> 30 minutes` and `<= 24 hours` | Automatically validate and `MERGE` into Silver; record late classification | Correct fact, affected Sydney day and MA range |
| `> 24 hours` | Keep raw record in Bronze; create a traceable historical work item, not a DQ rejection merely for age | No automatic historical Gold mutation until approved backfill |
| Explicit Historical Backfill of any age | Use the **same** parsing, validation, precedence and Silver `MERGE` logic | Recompute affected Gold after successful DQ gate |

**Age definition:** `processing/arrival_time_utc - bar_ts_utc` with consistent clock and explicit allowance for the source's bar-publication lag. The thresholds are **operational policy**, not Spark Watermark values. The system must be able to explain whether an event is normal, late-automatic, historical-pending, duplicate or invalid.

**Routing requirement:** A valid event older than 24 hours must not be silently lost or marked as invalid. Bronze preserves it; a durable historical work item must reference its Kafka provenance, business key, reason and processing status. Reuse an approved Ops table/contract or document any new permanent table in the architecture before implementation. Do not assume `ops.quarantine` is the default holding area for valid historical bars.

**Boundary cases:** Exactly 30 minutes is normal; exactly 24 hours is automatic. Test clock skew, negative apparent age, Yahoo source lag, replayed older records and restart. An explicit approved replay overrides the automatic age routing but **not** DQ or ADR-001 source-offset ordering rules.

### 5.2 Why Silver has no dedup watermark

- A Spark event-time watermark limits retained state for certain stateful streaming operations. It is not a universal late-data acceptance policy.
- Silver's correctness comes from `foreachBatch` + Delta `MERGE` on (`symbol`, `bar_ts`), with deterministic intra-batch selection and idempotent retry behavior.
- Do not add `.withWatermark("bar_ts", "10 minutes")` or `.dropDuplicates(["symbol", "bar_ts"])` as the only protection against cross-batch replay.
- If a future stateful aggregation genuinely needs a Spark watermark, configure and test it **independently**; Historical Backfill must still correct Silver/Gold outside that state boundary.
- `asx_dev.ops.watermarks` tracks **Delta CDF commit versions**, not Spark event-time watermarks.

### 5.3 Historical correction policy

- A duplicate unchanged bar is ignored.
- A changed bar uses **Last Arrival Wins** based on original Kafka source order within the same partition; an older replay never overwrites a newer accepted offset. Cross-partition conflicts require explicit review (ADR-001).
- Accepted correction produces a Silver Delta update and must be visible to downstream CDF processing.
- Gold fact uses `MERGE`; daily aggregation recomputes the affected Sydney date; MA recomputes the corrected and following affected output rows.
- Corrections and replay are idempotent: same inputs twice produce the same business output and no double-counted volume.

### 5.4 Configuration

Add these non-secret keys to `config/asx_index.json` in Phase 1/3 implementation:

```json
{
  "streaming_lateness_minutes": 30,
  "automatic_late_processing_hours": 24,
  "historical_backfill_enabled": true
}
```

Validate positive thresholds and that the automatic window exceeds the classification threshold. Keep the values configurable and reassess after observing actual arrival-delay distributions.

## 6. Streaming and CDF consistency

### 6.1 Kafka → Bronze

- Use `spark.readStream.format("kafka")` and append original Kafka fields to Delta.
- Store checkpoint under the approved `ops.checkpoints` volume; use distinct paths per stream and environment.
- Preserve offset semantics per topic-partition; never reset offsets or delete checkpoints to make tests pass.
- Restart with the same checkpoint and verify persisted source metadata.

### 6.2 Bronze → Silver

- Read Bronze as a streaming source and process with `foreachBatch`.
- Parse, validate, classify operational age and deterministically deduplicate candidate rows within each batch.
- For eligible automatic records, `MERGE` valid rows into Silver on (`symbol`, `bar_ts`).
- For valid `>24h` records, persist a retry-safe historical work item with provenance. This is a **routing decision**, not a quality failure.
- Quarantine invalid payloads and unresolved correction conflicts; preserve raw bytes and rule IDs.
- Handle empty batches and non-atomic Silver/quarantine/work-item writes with deterministic IDs and retry-safe ordering. A Spark `batchId` alone is not a globally unique record identity after checkpoint recreation.
- Prove a restarted or replayed batch does not duplicate Silver business rows or historical work items.

### 6.3 Silver CDF → Gold

- Enable CDF before the Silver changes that Gold must consume; verify the actual Databricks Runtime/CDF feature and retention settings.
- Track each consumer's last successfully applied **Delta commit version** in `asx_dev.ops.watermarks`.
- Define initial snapshot/bootstrap and retention-gap recovery. Do not silently skip missing versions.
- Process bounded CDF version ranges; `MERGE` fact updates and recompute affected daily and MA outputs.
- Gold target writes and cursor updates are not automatically one transaction. If the process crashes between them, re-read the same CDF range and safely repeat **all** required target writes.
- Advance a cursor only after its required Gold writes and matching DQ gate pass. Prevent concurrent consumers from racing on the same cursor.
- If Gold fact, daily and MA have independent consumers, track separate cursors and clearly define what “fully published” means.

### 6.4 Backfill interface with Phase 5

- Phase 3 owns reusable parsing, validation, deterministic precedence, Silver `MERGE` and Gold recomputation functions.
- Phase 5 owns the separate `ops/backfill_replay.py` operator entrypoint, approval, dry-run, source selection, interval bounds, run locks and recovery audit.
- The backfill tool invokes the **same** Phase 3 transformation functions; no separate simplified writer or direct Gold bypass.
- Prefer retained Bronze; use Kafka/Yahoo only when historical coverage exists. An unavailable interval is reported as a gap, never fabricated.
- Reconciliation confirms target counts, uniqueness, corrected daily/MA values and CDF cursor status after backfill.

## 7. Files and interfaces

| Path | Responsibility |
|---|---|
| `notebooks/bronze_kafka_stream.py` | Thin Kafka → Bronze streaming entrypoint |
| `notebooks/silver_events.py` | Thin Bronze → Silver `foreachBatch` entrypoint, late-age routing |
| `notebooks/gold_star_schema.py` | Gold fact/daily/dimensions via CDF |
| `notebooks/gold_streaming_aggregates.py` | MA5/MA20 incremental recomputation entrypoint |
| `src/asx_index/schema.py` | Canonical Spark OHLCV schema |
| `src/asx_index/parse.py` | JSON parsing, UTC normalization, structural validation |
| `src/asx_index/tables.py` | Deterministic Silver `MERGE`, Gold `MERGE`, CDF processing and recomputation |
| `src/asx_index/dq.py` | Basic invalid/conflict rule interface; Phase 4 expands quality rules |
| `src/asx_index/ops.py` | CDF cursor and historical-work-item persistence contracts |
| `config/asx_index.json` | 30-minute/24-hour/backfill settings and existing non-secret configuration |
| `ops/backfill_replay.py` | Phase 5 operator-controlled replay; not a duplicate transformation implementation |
| `tests/unit/test_parse.py` | Parse/schema/timestamp tests |
| `tests/unit/test_dedup.py` | Same-batch/cross-batch and replay idempotency |
| `tests/unit/test_transformation.py` | Gold fact/daily/MA calculation and correction tests |
| `tests/unit/test_late_arrivals.py` | Classification boundaries, historical routing and correction tests |
| `tests/integration/test_silver_to_gold_on_databricks.py` | Isolated Delta/CDF/replay integration test |
| `resources/asx_index.jobs.yml` | Independent streaming and incremental Gold tasks; dev only |

**Code convention:** Business logic belongs under `src/asx_index/`. Databricks `.py` notebooks use `# Databricks notebook source` and `# COMMAND ----------` markers and call shared functions. All changes are authored in VS Code and committed to GitHub.

## 8. Implementation tasks (small, sequential, testable)

### T1. Verify prerequisites and freeze transformation contracts

1. Verify Kafka topic, Unity Catalog schemas/permissions, checkpoint volume, Databricks compute and runtime/CDF capabilities.
2. Inspect actual Phase 2 message samples and Foundation config/schema.
3. Confirm operational age clock, source-publication lag, historical-work-item storage, ADR-001 Last Arrival Wins source ordering and MA trigger mode.
4. Record architecture decisions for any new permanent Ops contract.

**Evidence:** Resource checklist, sanitized sample, approved decision log.  
**Commit:** `docs: finalize transformation and late-arrival contracts`.

### T2. Build Kafka → Bronze streaming

1. Implement raw Kafka stream and append to `asx_dev.bronze.kafka_asx_index`.
2. Preserve key/value/topic/partition/offset/timestamp and ingestion timestamp.
3. Configure a dedicated durable checkpoint and ~30-second trigger.
4. Restart without deleting the checkpoint; verify no unexpected source replay.

**Evidence:** A real Kafka record is visible in Bronze with original payload and metadata.  
**Commit:** `feat: stream Kafka records to Bronze`.

### T3. Implement parsing, validation and arrival classification

1. Implement shared JSON parsing, UTC timestamp conversion, OHLC checks and nullable volume.
2. Classify valid events into `normal <=30m`, `automatic_late >30m <=24h`, and `historical_pending >24h`.
3. Distinguish invalid data from valid old data; preserve raw provenance for both.
4. Add boundary, DST, source-lag, malformed JSON and clock-skew tests.

**Evidence:** Deterministic classifications and valid/invalid results; tests pass.  
**Commit:** `feat: parse and classify ASX late arrivals`.

### T4. Implement watermark-independent Silver `MERGE`

1. Implement `foreachBatch` with deterministic intra-batch deduplication and Delta `MERGE` on (`symbol`, `bar_ts`).
2. Apply automatic records through 24 hours; route older valid records to durable historical work items.
3. Handle identical duplicates as no-ops and changed values under ADR-001 Last Arrival Wins source-offset rules.
4. Make Silver, quarantine and work-item writes idempotent under retries and partial failures.
5. Test cross-batch duplicates, same batch replay, a restart, 24-hour boundary and an approved historical correction.

**Evidence:** Silver unique keys remain unique; no `withWatermark` dependency; valid historical records remain traceable.  
**Commit:** `feat: implement idempotent Silver MERGE and late routing`.

### T5. Implement CDF cursor and Gold fact

1. Enable CDF before relevant test writes and initialize version-based consumer progress.
2. Define initial snapshot/CDF bootstrap and retention-gap failure behavior.
3. Idempotently `MERGE` accepted inserts/updates into Gold fact.
4. Simulate a crash after Gold write but before cursor update; rerun the same version safely.
5. Confirm historical corrections propagate without duplicate fact rows.

**Evidence:** Same CDF version replay produces one correct fact row per key; cursor advances only after success.  
**Commit:** `feat: build correction-safe CDF Gold fact`.

### T6. Implement daily aggregates and dimensions

1. Create `dim_index` and `dim_date` idempotently.
2. Compute Sydney trading dates and ordered first open/last close.
3. Implement the fixed policy: any NULL contributing volume → daily volume NULL and `volume_data_complete=false`; otherwise SUM and true.
4. Recompute affected dates when a late or corrected bar is accepted.
5. Test DST, UTC midnight boundary, null volume, corrected close and repeated replay.

**Evidence:** Daily values match fixtures; rerun does not duplicate trading dates or double-count volume.  
**Commit:** `feat: compute correction-safe daily ASX aggregates`.

### T7. Implement MA5/MA20 with historical recomputation

1. Implement ordered rolling means of 5 and 20 observed closes with explicit warm-up behavior.
2. For a changed bar, read sufficient preceding history and recompute that bar plus up to 19 subsequent output bars.
3. Upsert MA results by (`symbol`, `bar_ts`) and test out-of-order/corrected historical bars.
4. Run MA as hourly CDF incremental batch with its own `gold_ma` cursor; no continuous MA task.
5. Do not use a 10-minute watermark to discard old corrections.

**Evidence:** 5/20-observation fixtures and a correction affecting downstream MA outputs pass.  
**Commit:** `feat: compute replay-safe MA5 and MA20`.

### T8. End-to-end integration and historical replay contract test

1. Trace a real or clearly labeled controlled test Kafka record through Bronze, Silver and Gold.
2. Test 30-minute and 24-hour boundaries, an event older than 24 hours, duplicate/replay, newer-offset changed-value update and older-offset replay no-op; reserve conflict review for incomparable cross-partition ordering.
3. Invoke the shared transformation functions through an isolated approved backfill test, verifying Gold fact/daily/MA updates.
4. Simulate CDF cursor failure/retry, check DQ gate behavior and verify unique keys.
5. Run unit tests, lint and Databricks integration tests; record evidence and commit.

**Evidence:** End-to-end trace, no silent loss of historical events, correct Gold after approved backfill, and reproducible test results.  
**Commit:** `test: verify ASX transformation and late-arrival recovery`.

## 9. Testing and verification

### Local unit tests

```powershell
python -m pytest tests/unit/test_parse.py tests/unit/test_dedup.py tests/unit/test_transformation.py tests/unit/test_late_arrivals.py -q
ruff check src/asx_index notebooks tests/unit
```

**Required cases**
- Valid bar, invalid JSON/OHLC, missing volume, UTC/Sydney date conversion.
- Exactly 30 minutes late; just over 30 minutes; exactly 24 hours; just over 24 hours.
- Old valid event retained in Bronze and historical work item, not quarantined merely for age.
- Duplicate within and across batches; identical replay; changed values at higher original Kafka offset update Silver; older-offset replay does not overwrite; cross-partition conflict is reviewed.
- Crash between Silver and historical-work-item/quarantine writes; retry does not multiply records.
- CDF replay after Gold commit but before cursor update; retention gap stops processing.
- Daily recomputation, MA warm-up at 4/5/19/20 observations, corrected bar affecting following 19 outputs.
- Approved historical replay outside the automatic window updates Silver/Gold without duplicate keys.

### Databricks integration (opt-in, dev only)

```powershell
databricks bundle validate -t dev
# After reviewing dev resources and authenticating:
databricks bundle deploy -t dev
# Run the integration job by its actual resource key in resources/asx_index.jobs.yml.
```

Use isolated test tables and unique checkpoints; never reset a shared checkpoint or inject unlabeled synthetic records into business tables. If workspace/broker access is missing, mark the integration criterion **blocked**, not passed.

## 10. Acceptance criteria / Definition of Done

- [ ] Kafka → Bronze retains raw Kafka metadata/payload and resumes from a durable checkpoint.
- [ ] Silver parses and validates OHLCV with UTC timestamps and nullable volume.
- [ ] Silver uses `foreachBatch` + idempotent Delta `MERGE`; **no Spark watermark is required for deduplication**.
- [ ] One Silver row per (`symbol`, `bar_ts`) remains true across batches, retries and replay.
- [ ] `<=30m` events are normal; `>30m <=24h` events are automatically processed and measured.
- [ ] Valid `>24h` events remain in Bronze and a traceable historical workflow, not silently dropped or marked invalid merely for age.
- [ ] Explicit approved backfill can update Silver/Gold regardless of age through the same validation and MERGE logic.
- [ ] Identical duplicates are no-ops; changed values use **Last Arrival Wins by original Kafka offset** within the single MVP topic-partition. A stale replay cannot overwrite a newer accepted offset; cross-partition ordering requires review if the partition design changes.
- [ ] CDF commit-version cursor is initialized, persisted and only advanced after required successful Gold writes/gates.
- [ ] Gold fact, daily aggregates and MA5/MA20 correctly reflect accepted late/historical corrections.
- [ ] MA calculations use ordered 5/20 observations and recompute affected following outputs.
- [ ] Backfill and normal stream do not race unsafely on the same business keys/cursors.
- [ ] Long-running streaming tasks are independently startable.
- [ ] Unit tests and lint pass; isolated Databricks integration tests pass or blockers are recorded.
- [ ] One real Kafka-to-Gold trace and one correction/replay scenario have verified evidence.
- [ ] No secrets, destructive checkpoint resets or unapproved architecture changes are committed.
- [ ] Documentation, tests and Git commits match the implemented behavior.

**Completion gate:** A one-time successful stream run is not enough. Demonstrate duplicate safety, an automatic late correction, an older approved historical replay and correct Gold recomputation.

## 11. Risks, open decisions and handoff

| Risk / decision | Required treatment | Owner |
|---|---|---|
| Operational age vs source lag | Define clock and source-publication allowance; record measured delays | Phase 3 / Phase 6 |
| Corrected-value precedence | Never assume latest arrival is authoritative; approve deterministic policy | Phase 3 |
| Durable `>24h` routing | Choose existing Ops contract or approve new table before implementation | Phase 3 / Phase 5 |
| Non-atomic Silver/quarantine/work-item writes | Deterministic IDs and retry-safe write ordering | Phase 3 / Phase 4 |
| MA trigger and history | Independent job or micro-batch recomputation, with affected range refresh | Phase 3 |
| CDF retention and bootstrap | Explicit initial version/snapshot, retention-gap recovery and cursor semantics | Phase 3 / Phase 5 |
| Backfill concurrency | Lock/serialize competing writes; avoid unsafe cursor races | Phase 5 |
| DQ publication gates | Apply Phase 4 pre-publication checks for corrected Gold output | Phase 4 |
| Lateness metrics | Count normal, automatic late, historical pending, duplicates and corrections | Phase 6 |
| Dev job deployment | Package tasks and test isolation through DAB | Phase 7 |

### Handoff to Phase 4: Data Quality

Provide canonical Silver schema, parsing/validation outputs, correction-conflict rules, quarantine provenance, batch identifiers, idempotent sink contracts and Gold candidate/version boundaries. Phase 4 adds full rule actions, DQ metrics and pre-publication gates. **Valid historical data is not a DQ failure merely because it is older than 24 hours.**

### Handoff to Phase 5: Error Handling

Provide reusable Silver `MERGE` and Gold recomputation functions, historical-work-item contract, replay test fixtures, source availability assumptions and CDF cursor behavior. Phase 5 implements the separate, operator-approved `ops/backfill_replay.py` and checkpoint/restore recovery without bypassing these transformations.


## Architecture Decision Alignment (ADR-001 to ADR-005)

**Normative reference:** `docs/architecture-decisions.md`. Where an earlier planning sentence is ambiguous, the following decisions govern implementation and acceptance tests.

- **ADR-001:** Identical OHLCV is a no-op; changed OHLCV follows **Last Arrival Wins using the original Kafka offset within the same topic-partition**. Preserve topic/partition/offset in Silver. An older replay cannot overwrite a newer accepted source event; cross-partition same-key ordering requires explicit review.
- **ADR-002:** Gold consumers `gold_fact`, `gold_daily`, `gold_ma` each have an independent CDF commit-version cursor in `ops.watermarks`; each advances only after its own successful target write and matching DQ gate. Cross-table readiness is derived from all three, not one cursor.
- **ADR-003:** Historical Backfill is a **manual, unscheduled, dry-run-first, approval-controlled** Phase 5 job. Pause Silver and affected Gold writers, allow Bronze to continue, execute the bounded replay through shared transformations, verify, then resume existing checkpoints/cursors.
- **ADR-004:** Both normal updates and approved backfill call **one shared MA5/MA20 incremental recomputation function**, refreshing the corrected bar and up to 19 subsequent observed outputs for MA20.
- **ADR-005:** Ops table creation owners and logical schema contracts are fixed in the ADR document: Phase 3 `watermarks`, `historical_work_items`; Phase 4 `quarantine`, `dq_results`, `dq_gate_results`; Phase 5 `pipeline_runs`; Phase 6 `freshness_results`, `integrity_results`, `reconciliation_results`, `alerts`. Delta `MERGE`/conditional writes enforce idempotency; logical primary keys alone do not.

**Scope for Phase 3:** Implement Silver ordering, independent Gold cursors and shared MA recomputation.


---

**Sources:** Updated `docs/architecture.md` (late-arrival strategy amendment) and Phase 1–2 capability plans.  
**Development discipline:** small task → code → test → update docs/status → Git commit. Do not silently change the architecture.

## Transformation binding contract: candidate, independent cursors and replay

Each Gold consumer (`gold_fact`, `gold_daily`, `gold_ma`) runs: **fixed Silver CDF range → deterministic job-scoped Candidate DataFrame → DQ validation → matching gate PASS → own target MERGE → own cursor**. Candidate is not a permanent table. If deterministic reconstruction is impossible, use isolated staging. Each cursor advances independently after its own success. `fully_published_version` is the minimum of all three committed versions only if all initialized with matching successful gates, otherwise `NOT_READY`; this is not an atomic commit.

Normal new Kafka updates use original single-partition offset Last Arrival Wins; stale Bronze replay preserves its old offset and cannot overwrite newer Silver. A newly re-published stale Yahoo bar must not gain authority from its new offset. Approved Yahoo Historical Backfill (Phase 5) has no Kafka offset and uses a bounded, auditable override with before/after values and stable replay ID, while retaining the same validation and Silver MERGE. Add tests for gate-before-write, independent cursor failure, 4/5/19/20 warm-up, partial-null daily volume, stale source re-publish and approved override.
