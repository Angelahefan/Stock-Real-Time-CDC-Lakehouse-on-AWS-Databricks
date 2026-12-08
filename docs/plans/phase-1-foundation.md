# Phase 1 Capability Plan: Foundation

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Architecture baseline:** `docs/architecture.md` (v3 with late-arrival strategy amendment)  
**Target environment:** `dev` only (`asx_dev`)  
**Status:** Plan prepared; implementation and validation not yet confirmed  
**Delivery mapping:** Prepared in overall Step 2 (Planning); executed in Step 3 (Skeleton) and early MVP.

## 1. Objective

Establish a reproducible local Python/PySpark development environment, a minimal Databricks Asset Bundle (DAB) skeleton, shared OHLCV schema and validated non-secret configuration for the ASX 200 (`^AXJO`) 5-minute lakehouse. Incorporate the approved late-arrival settings at the **configuration-contract level**, without implementing the Silver/Gold late-arrival logic in Foundation.

**Success:** A developer can clone the repository, install dependencies, load and validate configuration, import the shared package, run meaningful unit tests and lint, and validate the `dev` bundle when workspace access is available.

## 2. Scope and non-goals

### In scope
- Inventory the existing repository and already-provisioned AWS/Databricks resources before changes.
- Create missing directories, Python package markers, requirements, tests and thin notebook stubs.
- Define `config/asx_index.json` and `config/data_slas.json`, including the **30-minute / 24-hour / backfill-enabled** policy.
- Validate configuration types, bounds and relationships.
- Define the canonical Spark OHLCV schema and local test fixture.
- Prepare a dev-only DAB, job-resource scaffold, required cluster-policy artifact and reviewed Unity Catalog setup reference.
- Document commands, results, blockers and Git commits.

### Out of scope
- Yahoo Finance polling and Kafka publishing (Phase 2).
- Streaming `foreachBatch`, Silver `MERGE`, CDF, Gold calculations and operational late-data routing (Phase 3).
- Historical Backfill execution, work-item lifecycle, checkpoint recovery and Delta restore (Phase 5).
- Full DQ engine, monitoring, alerting and CI/CD automation (Phases 4, 6 and 7).
- `prod`, Airflow, DLT, Terraform, Postgres, Debezium or recreating existing AWS infrastructure.

**Preserve existing work:** Inspect `src/ingestion/intraday_index_ingest.py` before editing it. Architecture notes about `yfinance`, Kafka or provisioned resources are historical design context, not proof of their current state.

## 3. Foundation contracts

| Area | Decision |
|---|---|
| Platform | Databricks on AWS; Unity Catalog `asx_dev` with `bronze`, `silver`, `gold`, `ops` schemas |
| Source | Yahoo Finance `^AXJO`, interval `5m`; Kafka topic `asx_index_5m` |
| Business key | (`symbol`, `bar_ts`), with `bar_ts` a UTC 5-minute bar-start timestamp |
| Event fields | `symbol STRING`, `bar_ts TIMESTAMP`, OHLC `DOUBLE`, `volume BIGINT NULL` |
| Missing volume | Preserve `NULL`; do not invent zero |
| Session | `Australia/Sydney`, nominal 10:00–16:00; holiday/partial-session policy refined later |
| Shared code | `src/asx_index/` holds reusable logic; notebook and CLI entrypoints remain thin |
| Secrets | Environment/approved secret providers only; never commit broker credentials or tokens |
| Deployment | DAB target `dev` only; `cluster_policy.json` is a required artifact, not automatically an applied workspace policy |
| Silver strategy | Phase 3 implements checkpointed `foreachBatch` + idempotent Delta `MERGE`; **no Spark watermark for Silver deduplication** |
| Late-data policy | 30-minute operational classification; 24-hour automatic correction window; separate controlled Historical Backfill |
| CDF progress | Commit-version cursor in `ops.watermarks`, distinct from Spark event-time watermarks |

### 3.1 `config/asx_index.json` contract

Create a **non-secret** JSON file with these baseline values:

```json
{
  "symbol": "^AXJO",
  "interval": "5m",
  "timezone": "Australia/Sydney",
  "session_start": "10:00",
  "session_end": "16:00",
  "kafka_topic": "asx_index_5m",
  "catalog": "asx_dev",
  "schemas": {
    "bronze": "bronze",
    "silver": "silver",
    "gold": "gold",
    "ops": "ops"
  },
  "dedup_keys": ["symbol", "bar_ts"],
  "volume_null_policy": "preserve_null",
  "streaming_lateness_minutes": 30,
  "automatic_late_processing_hours": 24,
  "historical_backfill_enabled": true
}
```

**Semantics:**

- `streaming_lateness_minutes=30` is a **classification threshold**, not a `.withWatermark()` value or data-rejection rule.
- Valid records arriving **after 30 minutes and up to 24 hours** remain eligible for automatic Silver `MERGE` and downstream Gold correction.
- Valid records **older than 24 hours** are retained in Bronze and referred to the controlled Historical Backfill workflow, not quarantined merely for age.
- Explicit approved Historical Backfill can process older data regardless of these operational thresholds, subject to source retention and DQ/precedence rules.
- Age is based on a consistent UTC arrival/processing time minus UTC `bar_ts`, with source-publication lag addressed by Phase 3. Do not implement that calculation in Foundation.

**Configuration validation:**

1. Required keys must exist with the expected JSON types. Reject booleans where positive integer thresholds are required.
2. `streaming_lateness_minutes` must be a positive integer; `automatic_late_processing_hours` must be a positive integer; the automatic window must be **strictly greater** than the classification window after converting both to the same unit.
3. `historical_backfill_enabled` must be a JSON boolean.
4. Validate symbol, interval, timezone, session time format, schema identifiers and dedup keys; fail fast on unsupported values.
5. Do not interpret either lateness value as Spark state retention, a DQ failure threshold or a Kafka retention guarantee.
6. Do not put Kafka bootstrap secrets, Databricks tokens or AWS credentials in the JSON file.

### 3.2 `config/data_slas.json` contract

Define initial **planned**, not observed, freshness targets: Silver 5 minutes, Gold fact 120 minutes, with trading-session applicability and configurable source grace period. Monitoring behavior is implemented in Phase 6. Do not conflate these SLAs with the 30-minute late-arrival classification.

## 4. Files to create or verify

| Path | Foundation deliverable / ownership |
|---|---|
| `README.md` | Quickstart, local commands, prerequisites and architecture link |
| `docs/architecture.md` | Preserve approved updated architecture and its change record |
| `docs/plans/phase-1-foundation.md` | This implementation plan |
| `config/asx_index.json` | Non-secret index, table, timezone and **new late-arrival** settings |
| `config/data_slas.json` | Planned Silver/Gold freshness targets |
| `requirements.txt` | Runtime dependencies, pinned after actual runtime compatibility check |
| `requirements-dev.txt` | `pytest`, `ruff`, local PySpark test dependencies |
| `src/asx_index/__init__.py` | Importable shared package marker |
| `src/asx_index/schema.py` | Canonical Spark OHLCV schema |
| `src/asx_index/config.py` (if needed) | Typed configuration loader/validator; document new permanent module in architecture |
| `src/asx_index/parse.py`, `tables.py`, `dq.py`, `ops.py` | Interface stubs only where needed; substantive behavior in later phases |
| `src/ingestion/intraday_index_ingest.py` | Preserve existing draft; Phase 2 owns ingestion |
| `notebooks/*.py` | Thin Databricks source-notebook entrypoint placeholders |
| `ops/*.py`, `sql/monitoring.sql` | Placeholders only; operational logic belongs to later phases |
| `databricks.yml` | Bundle `asx_index`, `resources/*.yml`, **dev only** |
| `resources/asx_index.jobs.yml` | Minimal valid dev job scaffold; do not schedule unfinished tasks |
| `resources/cluster_policy.json` | Required reviewed policy artifact; workspace application separate |
| `setup/setup_unity_catalog.sql` | Idempotent reference SQL for existing resources; no destructive setup |
| `tests/unit/conftest.py` | Local deterministic Spark fixture |
| `tests/unit/test_parse.py` | Foundation schema/config tests initially; parsing tests later |
| `tests/unit/test_config.py` (new) | Explicit threshold, type, boundary and non-secret config tests |
| `tests/unit/test_dq.py`, `test_dedup.py` | Tracked future test scaffolds, not false passing implementations |
| `tests/integration/test_silver_to_gold_on_databricks.py` | Isolated integration-test skeleton; execution deferred |
| `.github/workflows/ci-cd.yml` | CI/CD implementation deferred to Phase 7 |

**Placeholder rule:** A skipped test must explain why it is skipped and which phase will implement it. Do not count placeholder tests as implemented functionality.

## 5. Small implementation tasks

### F1. Inventory and preserve existing work

1. Inspect repository tree, `git status`, existing ingestion draft, Python/Databricks CLI versions and current environment.
2. Verify `asx_dev`, its schemas, storage credential `cred_asx_s3`, external location `el_asx_dev`, and volumes `ops.checkpoints` / `ops.schemas` where access permits.
3. Record confirmed, missing and inaccessible resources separately; do not recreate assets blindly.
4. Check whether the updated `docs/architecture.md` is the version committed in Git.

**Evidence:** Inventory with actual resource names and blockers; existing files preserved.  
**Commit:** `docs: inventory ASX foundation and existing assets` (if changed).

### F2. Create missing skeleton and local environment

1. Create only missing folders and Python package markers.
2. Select/pin a compatible Python/PySpark environment based on the actual Databricks Runtime.
3. Add runtime/dev requirements and PowerShell setup instructions.
4. Confirm imports and test tooling without requiring Kafka connectivity.

**Suggested PowerShell commands:**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest --version
```

**Evidence:** Local package imports and tools work; runtime versions documented.  
**Commit:** `chore: scaffold ASX lakehouse project`.

### F3. Implement validated configuration, including new late-data settings

1. Create `config/asx_index.json` and `config/data_slas.json` from Section 3.
2. Implement/reuse a shared configuration loader, with explicit type and value checks.
3. Validate the three new fields and their relationship; keep SLA thresholds independent.
4. Add unit tests for valid values, missing fields, negative/zero thresholds, boolean-as-integer mistakes, automatic window not greater than classification window, malformed timezone and non-boolean backfill flag.
5. Add `.gitignore` rules for `.venv`, `.env`, secrets, caches and local outputs.

**Evidence:** Valid config loads; invalid config fails clearly; no secret values committed.  
**Commit:** `feat: add validated ASX and late-arrival configuration`.

### F4. Define canonical OHLCV Spark schema

1. Implement `src/asx_index/schema.py` with a single `StructType` definition.
2. Use `TimestampType` for `bar_ts`, `DoubleType` for OHLC, `LongType` for nullable volume and `StringType` for symbol.
3. Document that parsing will convert source timestamps to UTC; a schema alone does not normalize timezones.
4. Test field names, order, types, nullability and representative DataFrame construction.

**Evidence:** Schema tests pass and missing volume remains `NULL`.  
**Commit:** `feat: define canonical ASX OHLCV schema`.

### F5. Establish tests and thin entrypoint conventions

1. Add a local Spark fixture with deterministic timezone/session settings.
2. Run meaningful schema/config tests, including the new late-arrival settings.
3. Prepare tracked future tests for parsing, DQ, dedup and an isolated Databricks integration test; do not imply they already pass.
4. Establish `.py` notebook markers (`# Databricks notebook source`, `# COMMAND ----------`) and shared `src/` import convention.
5. Document the distinction: **Phase 1 tests configuration; Phase 3 tests 30-minute/24-hour routing and Silver MERGE; Phase 5 tests Historical Backfill.**

**Evidence:** Foundation unit suite passes with real assertions; future tests are explicitly pending.  
**Commit:** `test: establish foundation and config test harness`.

### F6. Create safe dev-only Databricks foundation

1. Add `databricks.yml` with bundle name `asx_index`, `resources/*.yml` and target `dev` only.
2. Add minimal schema-valid job resources without enabling incomplete streams or automatic backfill.
3. Include `resources/cluster_policy.json` as a reviewed artifact; confirm policy creation/reference and compute permissions separately.
4. Keep S3/IAM/storage credential provisioning outside DAB; reference existing Unity Catalog resources safely.
5. Validate with authenticated CLI when workspace access is available.

```powershell
databricks bundle validate -t dev
```

**Evidence:** Bundle validates or the exact external blocker is recorded; no unintended deployment.  
**Commit:** `chore: add dev-only Databricks bundle foundation`.

### F7. Foundation review and handoff

1. Run tests, lint, bundle validation and secret/diff review.
2. Confirm the three new settings match the updated architecture and no 10-minute Silver watermark rule was reintroduced.
3. Record actual outcomes, skipped tests, environment, unresolved prerequisites and Git commit IDs.
4. Update README and hand off to Phase 2 ingestion and updated Phase 3 transformation.

**Evidence:** Acceptance checklist and reproducible command output.  
**Commit:** `docs: finalize ASX foundation handoff`.

## 6. Verification commands

```powershell
python -m pytest tests/unit -q
ruff check src tests/unit
databricks bundle validate -t dev
git status
git diff --check
```

`bundle validate` needs an authenticated CLI and workspace-specific configuration. Do not treat a blocked validation as passed. Do not run `bundle deploy` merely to satisfy Foundation acceptance; actual deployment automation belongs to Phase 7.

## 7. Acceptance criteria / Definition of Done

- [ ] Existing repo/cloud resources inventoried without overwriting working assets.
- [ ] Updated `docs/architecture.md` and this plan are committed.
- [ ] Local Python environment and package imports work reproducibly.
- [ ] `config/asx_index.json` contains **30**, **24**, and **true** for the approved late-arrival fields.
- [ ] Config validation rejects invalid types, zero/negative values and inconsistent thresholds.
- [ ] Documentation explicitly states the 30-minute setting is **not** a Spark watermark.
- [ ] Documentation states valid `>24h` data is eligible for controlled backfill, not automatic DQ quarantine.
- [ ] Planned Silver/Gold freshness SLAs remain separate from late-arrival routing.
- [ ] Canonical OHLCV schema has UTC timestamp contract and nullable volume; unit tests pass.
- [ ] `pytest tests/unit -q` and `ruff check src tests/unit` pass with meaningful tests.
- [ ] Notebook/source package conventions and isolated integration-test approach are documented.
- [ ] DAB has only `dev`; cluster-policy artifact exists and its workspace application is not assumed.
- [ ] `databricks bundle validate -t dev` passes or the specific blocker remains recorded and Foundation status partial.
- [ ] No credentials or secret connection strings committed.
- [ ] No Silver `MERGE`, Gold, Kafka or Backfill implementation is falsely claimed complete in Foundation.
- [ ] Verified results and Git commits are recorded.

**Completion gate:** Generated files alone do not complete Foundation. Record test results, bundle validation status and actual commit IDs.

## 8. Dependencies and open decisions

| Item | Foundation handling | Owner |
|---|---|---|
| Existing UC/S3 assets | Verify access and names; no blind recreation | Foundation |
| Python/PySpark compatibility | Pin after actual runtime check | Foundation |
| New lateness config | Validate 30-minute/24-hour/boolean policy now | Foundation |
| Age calculation/source lag | Only document contract now; implement and measure later | Phase 3 / Phase 6 |
| Silver dedup | No Spark watermark; `foreachBatch` + idempotent Delta `MERGE` | Phase 3 |
| Historical work-item storage | Approve durable Ops contract before implementation | Phase 3 / Phase 5 |
| Historical Backfill | Independent, approved, dry-run-first replay of any age if source retained | Phase 5 |
| Kafka connectivity and `yfinance` | Preserve existing draft; validate in ingestion work | Phase 2 |
| CDF cursor and Gold correction | Version-based progress and correction-safe recompute | Phase 3 |
| CI/CD identity and job schedules | Dev-only GitHub Actions/DAB automation | Phase 7 |

**Change control:** If implementation requires a new permanent module/table or changes an agreed contract, update `docs/architecture.md` and obtain review before changing code. This plan does not silently override the architecture.

## 9. Handoff

**To Phase 2:** Provide the validated symbol/topic/session config, importable Python environment, source schema and existing ingestion draft. The first source checkpoint is a successful `--dry-run` with real available Yahoo data; then test Kafka publishing separately.

**To updated Phase 3:** Provide the three validated lateness settings, canonical schema and test fixtures. Phase 3 implements actual classification, watermark-independent Silver `MERGE`, automatic correction through 24 hours, CDF-driven Gold updates and durable historical routing.

**To updated Phase 5:** Provide the `historical_backfill_enabled` configuration contract; Phase 5 owns the independent operator-approved replay and recovery tools. No backfill job is implemented in Foundation.


## Architecture Decision Alignment (ADR-001 to ADR-005)

**Normative reference:** `docs/architecture-decisions.md`. Where an earlier planning sentence is ambiguous, the following decisions govern implementation and acceptance tests.

- **ADR-001:** Identical OHLCV is a no-op; changed OHLCV follows **Last Arrival Wins using the original Kafka offset within the same topic-partition**. Preserve topic/partition/offset in Silver. An older replay cannot overwrite a newer accepted source event; cross-partition same-key ordering requires explicit review.
- **ADR-002:** Gold consumers `gold_fact`, `gold_daily`, `gold_ma` each have an independent CDF commit-version cursor in `ops.watermarks`; each advances only after its own successful target write and matching DQ gate. Cross-table readiness is derived from all three, not one cursor.
- **ADR-003:** Historical Backfill is a **manual, unscheduled, dry-run-first, approval-controlled** Phase 5 job. Pause Silver and affected Gold writers, allow Bronze to continue, execute the bounded replay through shared transformations, verify, then resume existing checkpoints/cursors.
- **ADR-004:** Both normal updates and approved backfill call **one shared MA5/MA20 incremental recomputation function**, refreshing the corrected bar and up to 19 subsequent observed outputs for MA20.
- **ADR-005:** Ops table creation owners and logical schema contracts are fixed in the ADR document: Phase 3 `watermarks`, `historical_work_items`; Phase 4 `quarantine`, `dq_results`, `dq_gate_results`; Phase 5 `pipeline_runs`; Phase 6 `freshness_results`, `integrity_results`, `reconciliation_results`, `alerts`. Delta `MERGE`/conditional writes enforce idempotency; logical primary keys alone do not.

**Scope for Phase 1:** Validate late-data configuration and shared schema; do not pre-create all Ops tables.


---

**Sources:** Updated `docs/architecture.md` (late-arrival strategy amendment) and existing Phase 1–7 planning conventions.  
**Development discipline:** small task → code → test → update docs/status → Git commit.

### Foundation contract clarification: Gold output semantics

This is a **schema/test contract only**, not a Foundation implementation: Gold MA has one row per valid Silver bar, with MA5 `NULL` for fewer than 5 observations and MA20 `NULL` for fewer than 20. Daily `volume` is `NULL` if any contributing bar volume is `NULL`; otherwise SUM, and `volume_data_complete BOOLEAN` indicates completeness. Phase 3 implements and tests these behaviors. No new Gold configuration flags are necessary.
