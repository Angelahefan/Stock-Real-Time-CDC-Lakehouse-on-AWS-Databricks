# Phase 7 Capability Plan: Deployment and CI/CD

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Architecture baseline:** `docs/architecture.md` (v3 with late-arrival strategy amendment)  
**Dependencies:** Phase 1 Foundation through updated Phase 6 Monitoring  
**Platform:** AWS + Databricks + Unity Catalog + GitHub Actions  
**Deployment target:** `dev` only (`asx_dev`)  
**Status:** Planning complete; no deployment or integration test is claimed to have passed  
**Delivery mapping:** Written in overall Planning Step 2; implemented in overall Automation Step 7 after MVP, baseline tests and hardening.

## 1. Objective

Deliver a reproducible, secure, **dev-only** deployment process for the `^AXJO` five-minute Yahoo Finance → Kafka → Bronze → Silver → Gold pipeline using Databricks Asset Bundles (DAB) and GitHub Actions. Keep VS Code/GitHub as the source of truth, validate code and bundle configuration on pull requests, deploy approved `main` changes to Databricks, and run isolated integration tests after deployment.

The updated architecture adds a **30-minute operational late-arrival classification**, **24-hour automatic correction window**, **watermark-independent Silver `foreachBatch` + Delta `MERGE`**, and a **separate, approval-controlled Historical Backfill Job**. Deployment must package and test these capabilities without allowing an alert, schedule or CI trigger to perform an unapproved historical replay.

**Success:** A trusted `main` commit deploys to `dev`, the integration-test job reaches a verified terminal success state, the normal pipeline handles late corrections safely, and Historical Backfill is separately runnable only through the approved operator path. Failed tests or unsafe configuration stop deployment.

## 2. Scope and non-goals

### In scope
- `databricks.yml` with **only** target `dev`, stable resource paths and `resources/*.yml` includes.
- Dev-only Databricks Jobs for independent streams, Gold batch/DQ gates, monitoring, EOD reconciliation and isolated integration testing.
- **Separate Historical Backfill Job** with explicit approval, dry-run default, bounded interval, source-coverage checks, concurrency protection and audit evidence.
- Runtime/package dependencies, compute policy checks, Unity Catalog permissions and secure credentials.
- GitHub Actions PR validation, trusted `main` deployment and post-deploy integration tests.
- Code rollback, drift review, deployment evidence and runbook handoff.

### Out of scope
- `prod`, `staging`, tag-based production promotion or other environments.
- Terraform provisioning of S3/IAM/storage credentials, Airflow, DLT, Azure CI/CD or a serving database.
- Reimplementing late-arrival classification, Silver `MERGE`, DQ rules, Gold recomputation or backfill business logic.
- Automatically executing Historical Backfill when a monitoring alert fires.
- Assuming Kafka is reachable from Databricks before testing the actual compute network path.

**Existing infrastructure:** Verify `asx_dev`, schemas `bronze`, `silver`, `gold`, `ops`, S3 `s3://databricks-stock-stream/asx_dev/` in `ap-southeast-2`, storage credential `cred_asx_s3`, external location `el_asx_dev`, and volumes `ops.checkpoints` / `ops.schemas`. Do not recreate existing resources blindly.

## 3. Deployment architecture

```mermaid
flowchart TD
  V[VS Code: src, notebooks, ops, config, YAML, tests] --> GH[GitHub]
  GH -->|PR to main| PR[Lint + unit tests + safe bundle validation]
  GH -->|trusted push to main| CI[Checks + authenticated dev deploy]
  CI --> DAB[Databricks Asset Bundle: dev]
  DAB --> ST[Independent Bronze / Silver / MA tasks]
  DAB --> GO[Gold candidate -> DQ gate -> publish]
  DAB --> MO[Monitoring / EOD reconciliation]
  DAB --> IT[Isolated integration-test job]
  DAB --> HB[Historical Backfill Job: no schedule]
  OP[Approved operator] -->|explicit parameters + approval| HB
  MO -.->|alert / work item only| OP
  HB -->|shared Phase 3 Silver MERGE + Gold recompute| GO
  IT --> CI
```

**Source of truth:** Git owns all business logic and Databricks resource definitions. Use the Databricks UI to inspect jobs, runs and tables; reconcile any emergency UI change into Git before the next bundle deployment.

## 4. Bundle and repository contracts

| Path | Responsibility |
|---|---|
| `databricks.yml` | Bundle `asx_index`, `resources/*.yml`, only `dev`, non-secret variables and stable deployment root |
| `resources/asx_index.jobs.yml` | Streaming, Gold, monitoring, EOD, isolated integration-test and **manual backfill** job resources |
| `resources/cluster_policy.json` | Required reviewed policy artifact; applying a workspace policy is a separate authorized step |
| `.github/workflows/ci-cd.yml` | PR checks and trusted `main` dev deployment |
| `requirements.txt`, `requirements-dev.txt` | Compatible pinned runtime and test dependencies |
| `src/asx_index/` | Shared parse, config, DQ, Silver `MERGE`, CDF/Gold and Ops logic |
| `src/ingestion/intraday_index_ingest.py` | Same producer logic for local and future job execution |
| `notebooks/*.py` | Thin Databricks notebook task entrypoints |
| `ops/backfill_replay.py` | Phase 5 approval-controlled Historical Backfill entrypoint |
| `ops/checkpoint_recovery.py`, `ops/rollback_restore.py` | Operator-controlled recovery, **never automatic** |
| `ops/freshness_checks.py`, `ops/pipeline_integrity_checks.py`, `ops/recon_eod.py` | Phase 6 monitoring and reconciliation |
| `config/asx_index.json` | 30-minute/24-hour/backfill-enabled configuration; no secrets |
| `config/data_slas.json` | Separate Silver/Gold freshness SLAs |
| `tests/unit/`, `tests/integration/` | Deterministic local tests and isolated Databricks tests |
| `setup/setup_unity_catalog.sql` | Reviewed setup/reference SQL, no destructive automatic provisioning |
| `docs/architecture.md`, `docs/plans/` | Approved architecture and capability plans |

### 4.1 Dev bundle requirements

- Name: `asx_index`; include `resources/*.yml`; target: **`dev` only**.
- Use a deterministic workspace root so repeated `bundle deploy -t dev` updates the same bundle-managed resources.
- Verify job ownership: DAB does not automatically adopt arbitrary existing UI-created jobs.
- Resolve runtime configuration and secret references at deployment/execution time; never hardcode credentials in YAML.
- Ensure `src/asx_index` imports work from all deployed notebook and Python task entrypoints.
- `cluster_policy.json` is an unused artifact in Git: the workspace
  is serverless-only (found 2026-12-10 at deploy), so no cluster
  policy is created or applied. Do not add one.
- Do not introduce a `prod` target, tag-based deploy or an automatic backfill schedule.

### 4.2 Approved late-data configuration

`config/asx_index.json` must expose:

```json
{
  "streaming_lateness_minutes": 30,
  "automatic_late_processing_hours": 24,
  "historical_backfill_enabled": true
}
```

**Meaning:** `30` classifies operational lateness, `24` limits **automatic** correction, and `true` enables the **separately approved** historical workflow. These settings are **not** Spark `.withWatermark()` thresholds, Kafka retention periods, or DQ rejection rules.

**Deployment check:** A code review or static test must reject a change that treats valid `>24h` data as invalid solely due to age, uses a 10-minute watermark as Silver's only deduplication mechanism, or schedules backfill without explicit approval.

## 5. Databricks Jobs design

### 5.1 Normal streaming

- Bronze Kafka stream and Silver stream use separate durable checkpoints under approved `ops.checkpoints` volume.
- Silver uses `foreachBatch` + idempotent Delta `MERGE` keyed by (`symbol`, `bar_ts`). Do **not** configure `.withWatermark()` as its deduplication or rejection boundary.
- Normal arrivals `<=30m` and valid late arrivals `>30m <=24h` follow the same Silver path; record classification metrics.
- Valid `>24h` arrivals remain in Bronze and a durable historical work-item contract, not age-only DQ quarantine.
- Start long-running streaming tasks independently; never chain endless streams sequentially behind each other's completion.
- Validate actual Databricks Jobs task modes and checkpoint permissions on the chosen runtime. Deployed streams are scheduled `available_now` micro-batches (Serverless cannot run continuous triggers); the notebooks' own default is also `available_now`.

### 5.2 Incremental Gold workflow

- Hourly Gold processing consumes Silver CDF **Delta commit versions**, not Spark event-time watermarks.
- Enforce **prepare candidate → DQ gate → publish** for the exact source/candidate version.
- Fact uses idempotent `MERGE`; daily recomputes affected Sydney trading dates; MA5/MA20 recomputes affected ranges, including up to 19 following observed bars after a corrected bar.
- Serialize overlapping consumers and cursor writes (`max_concurrent_runs: 1` or equivalent per consumer).
- For each `gold_fact`, `gold_daily`, `gold_ma`: version-pinned Candidate → DQ PASS → own target MERGE → **own** CDF cursor. Consumers advance independently; `fully_published_version` is the minimum committed version only when all three are initialized and gated, otherwise `NOT_READY`.
- EOD reconciliation runs after close under verified Sydney timezone/calendar semantics, not as an unconditional step of every hourly batch.

### 5.3 Separate Historical Backfill Job

**Resource:** A dedicated, clearly named **dev-only, manually invoked** Databricks Job that calls `ops/backfill_replay.py` and the same Phase 3 transformation functions.

**Mandatory execution controls:**

1. **No cron/continuous trigger and no automatic dependency** from monitoring alerts or EOD checks.
2. **Dry-run by default**; dry-run performs inspection/planning only and must not mutate Silver/Gold or checkpoints.
3. Explicit `--execute`, bounded UTC `--start`/`--end`, source choice (`bronze`, `kafka`, `yahoo`), incident/work-item ID, and an approved operator identity/authorization mechanism.
4. Validate that source history exists. Prefer Bronze; Kafka/Yahoo only when their historical coverage is sufficient.
5. Acquire a run lock or serialize with conflicting Silver/Gold writers and CDF consumers. The Job's concurrency limit alone may not serialize **different jobs** touching the same targets; implement a shared locking/cutover strategy.
6. **Override automatic age routing only**: valid >24-hour bars must reach the same parse/DQ/precedence/Silver `MERGE` path, not be requeued forever.
7. Require matching DQ gates before Gold publication and verify fact/daily/MA recomputation and CDF cursor correctness.
8. Record operator, parameters, run ID, affected range, source versions, outcome and post-run verification. A submitted run is not a successful recovery.
9. No direct unvalidated Gold write, no automatic checkpoint deletion and no bypass of ADR-001 source-offset Last Arrival Wins ordering.

**Approval boundary:** GitHub Actions may **deploy the definition** of the backfill job, but must not automatically **run an actual historical backfill**. CI can run an isolated dry-run or explicitly scoped synthetic integration test with a non-destructive test identity and resources.

### 5.4 Monitoring and recovery tasks

- Deploy freshness/integrity, lateness distribution, historical backlog, EOD reconciliation and alert tasks.
- Alerts can create work items or request review; they do not approve or execute backfill.
- Checkpoint recovery and Delta restore remain separate operator-controlled tools with explicit approval and dry-run defaults.
- Verify notification transport separately from storing `ops.alerts` records.

### 5.5 Isolated integration-test Job

- Define a dedicated dev-only integration-test job with isolated tables, checkpoint paths, test source records and cleanup.
- Cover Kafka → Bronze → Silver → Gold, duplicate/replay, automatic late correction, valid >24-hour historical routing, approved isolated backfill, DQ gate failures, Gold correction and CDF cursor retries.
- A CI integration test must **never** delete shared checkpoints, alter real index records, execute a real historical backfill or leave unmarked synthetic market data in business tables.
- Wait for the job's terminal status; a successful submission is not a passing test.

## 6. Compute, dependencies, identity and secrets

### Compute

- **Serverless only (2026-12-10):** the workspace rejects job
  clusters, so all jobs run on serverless compute. Notebook tasks
  omit cluster config; Python tasks need `environment_key` plus a
  job-level `environments` entry. The Serverless Starter SQL
  Warehouse is for SQL inspection, not a substitute for Spark
  notebook execution.
- Verify actual runtime and networking to Kafka from the chosen compute.
- Keep dev costs bounded; explicitly review long-running stream cost and shutdown/restart behavior.
- Ensure the backfill job's compute can access Bronze, Silver, Gold, Ops and required checkpoint volumes without excessive privileges.

### Dependencies

- Pin compatible runtime and dev dependencies; confirm `yfinance` and `confluent-kafka` where producer tasks need them.
- Package or otherwise consistently install shared `src/asx_index` modules for all job entrypoints; do not depend solely on local VS Code paths.
- Use thin `.py` notebook entrypoints with `# Databricks notebook source` / `# COMMAND ----------` markers where applicable.

### Authentication and least privilege

- Prefer a scoped Databricks service principal and supported workload identity/OIDC or an approved CI credential mechanism. Verify the actual workspace's authentication options before implementing workflow steps.
- AWS OIDC role assumption and Databricks workspace authentication are **separate**; one does not automatically grant the other.
- Keep GitHub deployment credentials available only to trusted deployment jobs, not untrusted/fork PRs.
- Store Kafka secrets in approved runtime secret mechanisms; never commit tokens, passwords or full secret-bearing connection strings.
- Separate **deployment permission** from **historical replay execution approval**. A CI identity able to deploy a job must not automatically be authorized to execute a destructive or consequential replay.
- Protect logs from secret leakage and record operator/incident identity for manual backfill.

## 7. GitHub Actions CI/CD contract

| Trigger | Required steps | Deployment / backfill |
|---|---|---|
| Pull request to `main` | Checkout, dependencies, `ruff`, unit tests, safe `bundle validate -t dev` | **No deploy; no backfill** |
| Trusted push to `main` | Same checks → authenticated `bundle deploy -t dev` → isolated integration job → terminal status | **Dev only; no real backfill** |
| Tag `v*.*.*` | Version tag only | **No production deployment** |
| Optional manual dispatch | Explicit dev-only validation/deploy with approvals | **No backfill unless separately authorized through its own job controls** |

### CI safety requirements

1. Fail on lint/unit errors before deployment.
2. Run `databricks bundle validate -t dev` before deploy; use safe handling for fork PRs that cannot receive workspace credentials.
3. Restrict deploy to trusted `main` events, approved environments and least-privilege identities.
4. Serialize concurrent deployments to the same dev bundle.
5. Deploy resource definitions without automatically executing Historical Backfill.
6. Run an isolated integration job and wait for a terminal result; fail CI if the job fails or times out.
7. Record deployed commit SHA, target, resource keys, job/run IDs and test outcomes.
8. Ensure a tag cannot trigger production deployment.
9. Do not expose secrets in logs or grant untrusted PR code deployment credentials.

### Commands

```bash
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest tests/unit -q
ruff check src notebooks ops tests/unit
databricks bundle validate -t dev
# Authorized main-branch deploy only:
databricks bundle deploy -t dev
```

The integration job invocation must use the **actual resource key** in `resources/asx_index.jobs.yml`. Do not invent the key or treat job submission as completion.

## 8. Deployment safety, drift and rollback

### Pre-deployment review

- Confirm commit SHA, target workspace, authenticated identity and `dev` bundle root.
- Inspect existing UI-managed versus bundle-managed jobs and expected resource changes.
- Verify Unity Catalog permissions, Kafka connectivity, checkpoint paths, compute policy and runtime secrets.
- Confirm lateness configuration matches `30` minutes / `24` hours / backfill enabled.
- Confirm Silver is configured for `foreachBatch` + `MERGE`, with no age-only quarantine rule.
- Confirm Historical Backfill has **no schedule**, defaults to dry-run and requires execution approval.
- Confirm tests use isolated tables/checkpoints and no unreviewed `VACUUM`, `RESTORE`, checkpoint deletion or table recreation is included.
- Record known-good commit and current job configuration before deployment.

### Failure handling

| Failure | Response |
|---|---|
| Bundle validation fails | Stop; fix YAML/variables/permissions and revalidate |
| Deploy partially fails | Inspect bundle state and managed resources; do not change deployment root to hide failure |
| Integration test fails | Fail CI; preserve logs/run IDs; diagnose code, data, auth or infrastructure |
| Backfill approval missing | Reject execution; dry-run/report only |
| Backfill source history unavailable | Record `UNRECOVERABLE`/gap; do not fabricate data |
| Backfill partially writes Gold | Use Phase 5 idempotent CDF/recompute recovery; do not prematurely advance cursor |
| Code regression | Redeploy reviewed known-good commit to `dev` |
| Data corruption | Use Phase 5 reviewed forward correction/Delta restore; code rollback alone does not restore Delta data |
| UI/bundle drift | Reconcile resource definitions into Git before next deployment |
| Secret exposure | Revoke/rotate credentials and follow approved remediation process |

**Important:** A bundle redeploy does not automatically restore Delta table versions, rewind CDF cursors or repair a checkpoint. These are separate data-recovery decisions.

## 9. Implementation tasks (small, sequential, testable)

### DEP1. Inventory deployment prerequisites

1. Inspect actual Phase 1–6 code, configs, DAB files, jobs, tests and Ops contracts.
2. Verify Databricks CLI authentication, `asx_dev`, serverless
   compute, Kafka network path and permissions.
3. Identify UI-managed versus bundle-managed resources and approved historical-work-item storage.
4. Confirm late-arrival and backfill behavior is implemented/tested before deployment automation.

**Evidence:** Environment inventory, ownership map and explicit blockers.  
**Commit:** `docs: inventory dev deployment and backfill prerequisites`.

### DEP2. Finalize dev-only Asset Bundle

1. Complete `databricks.yml` and `resources/asx_index.jobs.yml` with **only** `dev`.
2. Use stable deployment paths, validated non-secret variables and approved policy references.
3. Package shared Python modules and notebook/ops entrypoints consistently.
4. Add the separate **unscheduled** Historical Backfill job definition; no automatic invocation.
5. Run `databricks bundle validate -t dev` and inspect intended resource mapping.

**Evidence:** Bundle validates; backfill resource exists as manual/approval-controlled and no production target exists.  
**Commit:** `chore: finalize dev bundle and manual backfill resource`.

### DEP3. Configure streaming, Gold, monitoring and backfill Jobs

- Define independently startable Bronze and Silver streaming tasks with distinct checkpoints. **MA is an hourly CDF incremental batch consumer** in Gold, not a continuous streaming task and does not need a streaming checkpoint.
2. Define hourly Gold prepare → DQ gate → publish and serialized CDF consumers.
3. Define monitoring/EOD schedules with verified `Australia/Sydney` behavior.
4. Define backfill parameters, dry-run default, approval boundary, concurrency/locking and audit output.
5. Define isolated integration-test job and bounded retry/notification settings.

**Evidence:** Job graph has no blocking endless-stream chain; no backfill cron/alert trigger; schedules handle DST.  
**Commit:** `feat: define late-aware ASX dev job orchestration`.

### DEP4. Validate manual dev deployment

1. Authenticate with approved dev identity and review target/resource changes.
2. Validate then manually deploy the bundle to `dev`.
3. Inspect workspace files, job definitions, compute and permissions.
4. Run a small isolated import/Delta test and a **backfill dry-run only**; verify no business-table mutation.
5. Record resource keys, job IDs, workspace paths and commit SHA.

**Evidence:** Manual dev deploy succeeds; isolated job and backfill dry-run pass without touching shared data.  
**Commit:** `docs: record safe manual dev deployment`.

### DEP5. Implement PR CI

1. Add `.github/workflows/ci-cd.yml` with Python setup, dependency installation, `ruff`, unit tests and safe dev bundle validation.
2. Add regression tests for 30-minute/24-hour routing, watermark-independent Silver `MERGE`, DQ separation and historical replay authorization.
3. Prevent deployment secrets from reaching untrusted/fork PR jobs.
4. Verify one passing PR and one intentionally failing check; no PR deployment.

**Evidence:** PR checks enforce contracts without deployment or backfill execution.  
**Commit:** `ci: validate ASX late-aware code and bundle on PRs`.

### DEP6. Implement trusted main-branch dev deployment

1. Configure least-privilege Databricks CI identity and protected GitHub environment.
2. Restrict deployment to trusted pushes on `main` after passing checks.
3. Serialize dev deployments and run `databricks bundle deploy -t dev`.
4. Run the isolated integration-test job and wait for terminal success/failure.
5. Capture commit SHA, bundle target, job/run IDs and results; confirm no real Historical Backfill was automatically executed.

**Evidence:** Controlled merge deploys dev and passes terminal integration test; failed test fails workflow.  
**Commit:** `ci: deploy and verify late-aware ASX dev bundle`.

### DEP7. Verify security, approval, rollback and drift

1. Confirm version tags do not trigger production deployment.
2. Verify CI identity cannot silently bypass historical replay approval.
3. Attempt a backfill execution without approval in an isolated test; confirm it is rejected and dry-run makes no writes.
4. Rehearse safe known-good commit redeploy and resource drift reconciliation.
5. Review logs for secrets, job costs, concurrency and accidental long-running tasks.

**Evidence:** Approval guard, rollback and drift checklist with non-destructive test results.  
**Commit:** `test: verify backfill deployment safeguards and rollback`.

### DEP8. End-to-end release rehearsal and handoff

1. Run all unit tests/lint and bundle validation, then deploy to `dev`.
2. Execute isolated Kafka → Bronze → Silver → Gold tests, including automatic late correction.
3. Test a valid `>24h` record routed to historical work, then an explicitly approved **isolated** backfill that updates Silver/Gold and passes DQ.
4. Verify corrected daily and MA5/MA20, duplicate replay idempotency and CDF cursor crash/retry behavior.
5. Verify monitoring/backlog alerts and EOD reconciliation without auto-running backfill.
6. Record commit SHA, job/run IDs, source/Delta versions, test evidence, known limitations and operating-cost assumptions; update docs and commit.

**Evidence:** Reproducible release report from Git commit through verified dev jobs, with historical correction and approval controls demonstrated.  
**Commit:** `docs: finalize late-aware ASX dev deployment runbook`.

## 10. Testing and verification

### Local / PR tests

```powershell
python -m pytest tests/unit -q
ruff check src notebooks ops tests/unit
databricks bundle validate -t dev
```

### Authorized manual dev deployment

```powershell
databricks auth describe
databricks bundle validate -t dev
databricks bundle deploy -t dev
# Use the actual integration job resource key from resources/asx_index.jobs.yml:
# databricks bundle run -t dev <integration-job-resource-key>
```

### Required integration assertions

- Bundle updates intended dev resources and no unrelated UI-managed jobs.
- Shared Python package imports from all relevant job entrypoints.
- Kafka connectivity, checkpoint volumes and Unity Catalog permissions work on actual job compute.
- A controlled Kafka record reaches Bronze, Silver and Gold.
- Silver deduplicates with `foreachBatch` + `MERGE` across batches/replays, **without** a Spark dedup watermark.
- Exactly 30-minute and 24-hour boundary cases are classified correctly.
- Valid `>24h` record remains in Bronze/historical work item and is not quarantined merely for age.
- Historical Backfill Job has **no schedule**, defaults to dry-run and rejects unapproved execution.
- Approved isolated backfill reuses Silver validation/`MERGE` and corrects Gold fact, affected Sydney day and MA5/MA20.
- Repeated backfill yields identical business results, not duplicate keys or double-counted volume.
- Failed DQ gate blocks Gold; CDF cursor does not advance after partial failure.
- Monitoring reports late distributions, historical backlog, replay outcome and corrected Gold progress.
- CI fails on terminal integration-job failure, not only submission failure.
- Version tags never deploy to production.

**Isolation:** Use dedicated test tables/checkpoints and labeled test data. Never delete shared checkpoints or inject synthetic market data into live business tables.

## 11. Acceptance criteria / Definition of Done

- [ ] DAB name/target/resource includes are correct; **only `dev` exists**.
- [ ] Stable bundle deployment root and resource ownership are documented.
- [ ] `cluster_policy.json` exists and actual policy use/permissions are verified.
- [ ] Shared modules and thin notebook/ops entrypoints import on selected job compute.
- [ ] Independent streams have separate durable checkpoints and no blocking sequential chain.
- [ ] Silver deploys `foreachBatch` + idempotent `MERGE` with no watermark-based dedup requirement.
- [ ] Late-arrival config contains `30`, `24`, `true`, and tests enforce its semantics.
- [ ] Gold CDF candidate → gate → publish and cursor serialization are correct.
- [ ] Historical Backfill is a **separate unscheduled dev Job**, dry-run by default and approval-controlled.
- [ ] CI deployment identity does not automatically authorize real historical replay.
- [ ] Valid `>24h` events remain recoverable; no age-only quarantine/rejection.
- [ ] Approved backfill can update Silver/Gold regardless of age when source history exists, without bypassing DQ.
- [ ] Corrected Gold fact/daily/MA outputs and idempotent replay are integration-tested.
- [ ] Monitoring/EOD schedules are Sydney/DST-aware and do not auto-trigger backfill.
- [ ] `databricks bundle validate -t dev` and reviewed manual dev deploy pass.
- [ ] PR workflow runs lint, unit tests and safe validation, without deployment.
- [ ] Trusted `main` workflow deploys **dev only**, runs isolated integration tests and checks terminal result.
- [ ] Untrusted PRs cannot access deployment credentials; tags do not deploy production.
- [ ] Deployment failure, known-good redeploy and resource drift are handled in documented runbooks.
- [ ] No credentials, destructive checkpoint resets, unapproved Delta restores or unrelated job changes are committed.
- [ ] Verified results, job/run IDs, docs and Git commits are recorded.

**Completion gate:** A passing `bundle validate` or deploy alone is insufficient. Demonstrate a trusted `main` dev deployment, a terminal successful integration job, a failing test that correctly fails CI, and a separately approved isolated historical backfill that safely corrects Gold.

## 12. Risks and decisions

| Risk / decision | Mitigation |
|---|---|
| Kafka inaccessible from Databricks | Test DNS/network/TLS/auth on actual job compute; producer may remain local until approved |
| SQL Warehouse vs PySpark | Use compatible job compute; SQL Warehouse is for inspection |
| Continuous stream cost | Review sizing, stop/restart and dev budget |
| Backfill approval vs deploy permission | Separate identities/controls; deployment must not imply replay authorization |
| Live/backfill concurrency | Shared lock or controlled cutover, not only per-job concurrency limit |
| Historical source retention | Check Bronze/Kafka/Yahoo availability before execution; never fabricate data |
| Changed-value precedence | ADR-001 Last Arrival Wins on original Kafka topic-partition offset; cross-partition ambiguity requires review |
| CDF cursor and Gold partial writes | Serialize consumers and test idempotent version-range replay |
| UI vs bundle drift | Git is source of truth; review bundle ownership |
| Code rollback vs data rollback | Redeploying code does not restore Delta tables/checkpoints; use Phase 5 recovery separately |
| Integration-test pollution | Isolate tables, consumer groups, checkpoint paths and cleanup |
| Secrets in CI | Restrict credentials to trusted jobs and approved runtime secret stores |

## 13. Final handoff and next implementation step

After this plan is complete, the seven capability plans align with the updated architecture. Do **not** begin by enabling CI/CD or scheduling a real backfill. Follow the overall delivery order:

1. **Step 3 Skeleton:** Foundation F1 inventory, then create only missing directories, configuration and tests.
2. **Step 4 MVP:** Get Kafka → Bronze → Silver → Gold working with watermark-independent Silver `MERGE`.
3. **Step 5 Baseline Testing:** Verify duplicate/replay correctness and basic Gold outputs.
4. **Step 6 Hardening:** Implement DQ gates, historical work items, approved backfill, recovery and monitoring.
5. **Step 7 Automation:** Connect GitHub Actions, dev-only bundle deployment and isolated integration tests.

For each small task: implement → verify → document results → Git commit. Do not silently change the architecture or claim tests passed before execution.


## Architecture Decision Alignment (ADR-001 to ADR-005)

**Normative reference:** `docs/architecture-decisions.md`. Where an earlier planning sentence is ambiguous, the following decisions govern implementation and acceptance tests.

- **ADR-001:** Identical OHLCV is a no-op; changed OHLCV follows **Last Arrival Wins using the original Kafka offset within the same topic-partition**. Preserve topic/partition/offset in Silver. An older replay cannot overwrite a newer accepted source event; cross-partition same-key ordering requires explicit review.
- **ADR-002:** Gold consumers `gold_fact`, `gold_daily`, `gold_ma` each have an independent CDF commit-version cursor in `ops.watermarks`; each advances only after its own successful target write and matching DQ gate. Cross-table readiness is derived from all three, not one cursor.
- **ADR-003:** Historical Backfill is a **manual, unscheduled, dry-run-first, approval-controlled** Phase 5 job. Pause Silver and affected Gold writers, allow Bronze to continue, execute the bounded replay through shared transformations, verify, then resume existing checkpoints/cursors.
- **ADR-004:** Both normal updates and approved backfill call **one shared MA5/MA20 incremental recomputation function**, refreshing the corrected bar and up to 19 subsequent observed outputs for MA20.
- **ADR-005:** Ops table creation owners and logical schema contracts are fixed in the ADR document: Phase 3 `watermarks`, `historical_work_items`; Phase 4 `quarantine`, `dq_results`, `dq_gate_results`; Phase 5 `pipeline_runs`; Phase 6 `freshness_results`, `integrity_results`, `reconciliation_results`, `alerts`. Delta `MERGE`/conditional writes enforce idempotency; logical primary keys alone do not.

**Scope for Phase 7:** Deploy unscheduled backfill resource and enforce CI/operator authorization separation.


---

**Sources:** Updated `docs/architecture.md` (late-arrival amendment), updated Phase 1/3/4/5/6 plans and original Phase 7 deployment scope.  
**Working discipline:** small task → code → test → update docs/status → Git commit.

### Planned Databricks Job resource-key mapping

Define **seven separate Databricks Jobs** in `resources/asx_index.jobs.yml` with these planned resource keys (not existing Job IDs):

| Resource key | Tasks / cadence |
|---|---|
| `asx_bronze_stream` | Kafka → Bronze; independent long-running stream |
| `asx_silver_stream` | Bronze → Silver; independent long-running stream |
| `asx_gold_batch` | Hourly CDF fact, daily, MA consumers; each Candidate → DQ Gate → MERGE → own cursor |
| `asx_monitoring` | Scheduled freshness/integrity/alerts |
| `asx_eod_reconciliation` | Sydney after-close reconciliation, no automatic real backfill |
| `asx_historical_backfill` | **Unscheduled**, manual approval and dry-run default |
| `asx_integration_test` | CI-triggered isolated tests |

The Gold batch uses three independently cursor-managed consumers; no never-ending MA streaming task. Confirm keys in actual YAML before invoking `databricks bundle run`. Deployment tests must include pre-write gate, independent cursors/readiness, NULL volume/MA warm-up and approved Yahoo override. GitHub Actions may deploy the backfill definition but must not automatically execute a real replay.
