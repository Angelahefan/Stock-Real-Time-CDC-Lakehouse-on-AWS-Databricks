# ASX 200 5-Minute Index Lakehouse

Real-time (5-minute poll) ASX 200 index (`^AXJO`) pipeline: Yahoo Finance via
`yfinance` → Kafka → Databricks on AWS (Unity Catalog `asx_dev`, Delta Lake,
Bronze / Silver / Gold). Development environment only — no production target.

- Architecture: [`docs/architecture.md`](docs/architecture.md)
- Binding decisions: [`docs/architecture-decisions.md`](docs/architecture-decisions.md)
- Phase plans: [`docs/plans/`](docs/plans/) (Phase 1 Foundation … Phase 7 Deployment)

## Status

- **Step 1 — done:** catalog `asx_dev` with schemas `bronze`, `silver`, `gold`,
  `ops` created on S3 (`s3://databricks-stock-stream/asx_dev/`, region
  `ap-southeast-2`).
- **Phase 1 — done:** project skeleton (folders, config, schema, interface
  stubs, tests). Local checks pass: `pytest` 124 passed / 2 skipped, `ruff`
  clean. `databricks bundle validate -t dev` is still blocked (no
  Databricks CLI / workspace access here).
- **Phase 2 — done:** ingestion (`src/ingestion/intraday_index_ingest.py`)
  fetches real `^AXJO` 5-minute bars via `yfinance` and publishes
  deterministic JSON to Kafka topic `asx_index_5m` (key `symbol|bar_ts`,
  UTC ISO bar start). Broker is Aiven for Apache Kafka (free tier),
  SASL_SSL/PLAIN; the Databricks secret holds the password, never the code.
  Live run 2026-12-09 published 41 real bars to Aiven, acked=41, failed=0,
  verified by consuming the topic back.
- **Phase 3 — code done, Databricks run in progress:** transformation
  (parse/validate, late-arrival routing, Last Arrival Wins dedup, Silver
  `foreachBatch` MERGE, Gold fact/daily/MA5/MA20 via CDF cursors) is
  implemented and pushed. Bronze Databricks fixes landed 2026-12-09
  (repo-root import for Git-folder runs, `available_now` default for
  ad-hoc runs, shaded JAAS login module,
  Aiven CA PEM truststore). Silver/Gold runs on Databricks still pending;
  first live end-to-end trace (Yahoo → Aiven → Bronze → Silver → Gold)
  awaits a market-hours producer run.
- **Phase 4 — code done, Databricks run pending:** data quality (DQ rule
  engine with quarantine/warn/fail actions, deterministic quarantine and
  `dq_results` writers, dataset-level checks, version-bound Gold
  publication gate, quarantine review) is implemented locally. Local
  checks pass: `pytest` 173 passed / 1 skipped, `ruff` clean. The
  Spark writers and gate are written but unexecuted on Databricks;
  the opt-in integration test is
  `tests/integration/test_data_quality_on_databricks.py`.
- **Phase 5 — code done, Databricks run pending:** error handling and
  recovery (shared error taxonomy with stable codes and bounded
  retries, `ops.pipeline_runs`, restart safety, operator-controlled
  Historical Backfill, checkpoint recovery, CDF / partial Gold-write
  recovery, reviewed Delta restore) is implemented locally, including
  the audit M3 fix: producer `--replay` marks re-published bars
  `ingestion_mode: "replay"` and Silver treats them as stale without
  an approved override. Local checks pass: `pytest` 264 passed /
  1 skipped, `ruff` clean. The opt-in integration test is
  `tests/integration/test_recovery_on_databricks.py`; see the
  [operator recovery runbook](#operator-recovery-runbook-phase-5).
- **Phase 6 — code done, Databricks run pending:** monitoring,
  integrity and reconciliation (session-aware freshness checks,
  Kafka/Silver/CDF integrity checks, EOD reconciliation with
  controlled replay, lateness/backlog metrics, deduped alert catalog)
  is implemented locally. Local checks pass: `pytest` 348 passed /
  1 skipped, `ruff` clean. The opt-in integration test is
  `tests/integration/test_monitoring_on_databricks.py`; see the
  [operator monitoring runbook](#operator-monitoring-runbook-phase-6).
  Phase 6 audit fixes (2026-12-09, pushed, latest commit `3f314bc`):
  naive-vs-aware datetime normalisation at the Spark-read boundary,
  the monitoring aggregation step wiring lateness/backlog metrics and
  all 13 alert types to the entrypoints, the corrected 2027 ASX
  calendar, the hourly-MA grace for correction checks, the gold_ma
  job, and `spark_python_task` for the monitoring CLIs. The M1 fix
  added the `ops.monitoring_metrics` table, accepted by Angela and
  recorded in `docs/architecture-decisions.md` §6.13.
- **Phase 7 — code done, workspace steps pending:** deployment
  (dev-only bundle with serverless compute and bundle-relative
  paths, `ops/run_integration_test.py` smoke-test job, pinned
  dependencies, CI workflow proposal in
  `docs/ci-cd-workflow-proposal.md`). Local checks pass: `pytest`
  367 passed / 1 skipped, `ruff` clean. Everything that needs the
  Databricks workspace, the CLI, or GitHub settings is a manual step
  in the [deployment runbook](#deployment-runbook-phase-7) and is
  NOT DONE here.

## Ingestion (Phase 2)

```powershell
# Print what would be published; sends nothing to Kafka
python src/ingestion/intraday_index_ingest.py --dry-run --once

# One live cycle (Sydney session 10:00-16:00 weekdays, plus post-close grace)
python src/ingestion/intraday_index_ingest.py --once

# Bounded source republish for an explicit UTC range (NOT the Phase 5
# approved historical backfill)
python src/ingestion/intraday_index_ingest.py --dry-run `
  --replay-start 2026-12-07T23:00:00Z --replay-end 2026-12-07T23:30:00Z
```

Kafka bootstrap comes from `KAFKA_BOOTSTRAP_SERVERS` (local-dev default
`localhost:9092`). No credentials are stored in this repository.

## Kafka on Aiven (cloud broker for Databricks)

The Databricks workspace cannot reach a broker on a laptop, so the dev
cloud broker is **Aiven for Apache Kafka (free tier)**: create the
service in the [Aiven console](https://console.aiven.io/) (Apache Kafka,
Free plan; take the region Aiven assigns — free-tier regions are
limited), then create topic `asx_index_5m` with **exactly 1 partition**
(the free tier allows 1 or 2 per topic; ADR-001 requires 1).

The producer reads everything from the environment — never from a file:

| Variable | Where it comes from in the Aiven console |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Service overview → **Service URI** (`host:port`) |
| `KAFKA_SASL_USERNAME` | Service overview → service user (e.g. `avnadmin`) |
| `KAFKA_SASL_PASSWORD` | Service user password (shown once at creation / reset in console) |
| `KAFKA_SSL_CA_LOCATION` | Download the service CA certificate, save its path here |

With no `KAFKA_SASL_USERNAME` set, the producer stays plaintext
(local `localhost:9092`). With it set, the client switches to
SASL_SSL/PLAIN automatically (`src/ingestion/intraday_index_ingest.py`,
`get_kafka_client_config`). The password is never logged or committed.

```powershell
# Dry-run only (no Kafka writes; still needs no broker)
python src/ingestion/intraday_index_ingest.py --dry-run --once

# One live cycle against Aiven (Windows PowerShell; set the vars first)
$env:KAFKA_BOOTSTRAP_SERVERS = "<Service URI>"
$env:KAFKA_SASL_USERNAME = "<service user>"
$env:KAFKA_SASL_PASSWORD = "<service password>"
$env:KAFKA_SSL_CA_LOCATION = "<path to ca.pem>"
python src/ingestion/intraday_index_ingest.py --once
```

The same round-trip test works against Aiven when the variables above
are set: `$env:ASX_KAFKA_INTEGRATION=1; python -m pytest
tests/integration/test_ingestion_kafka.py -q`. On Databricks, the
Bronze notebook (`notebooks/bronze_kafka_stream.py`) takes the bootstrap
address from the `kafka_bootstrap_servers` widget and the SASL password
from the Databricks secret scope `asx-kafka`, key `sasl-password` — see
the notebook header comment.

## Operator recovery runbook (Phase 5)

All recovery tools are dry-run / read-only by default and never start a
stream, delete a checkpoint, or restore a table without explicit approval.
Every run is recorded in `asx_dev.ops.pipeline_runs` (one row per
`(run_id, attempt_id)`; a retried attempt replaces its own row, distinct
attempts are kept as failure history). Error messages in the table are
sanitized — tokens, passwords and URL credentials are redacted.

### Error codes (see `src/asx_index/errors.py`)

| Code | Severity | Retryable | Meaning / first action |
|---|---|---|---|
| `SOURCE_TRANSIENT` | warning | yes | Yahoo/Kafka blip — bounded retry (3 attempts), then check the source |
| `KAFKA_AUTH_CONFIG` | error | no | SASL credentials/config wrong — check the `asx-kafka` secret, do not paste the password in chat |
| `CHECKPOINT_INVALID` | error | no | Checkpoint corrupt or boundary outside retained history — use `ops/checkpoint_recovery.py` |
| `CDF_GAP` | critical | no | Consumer cursor is behind the earliest retained Silver version — never jump the cursor; plan an approved snapshot/rebuild |
| `DQ_GATE_FAILURE` | error | no | Gold gate FAIL — fix the data, do not bypass the gate |
| `DATA_INVALID` | error | no | Bad payload/schema — quarantine, fix the source |
| `DELTA_CONFLICT` | warning | yes | Transient Delta write conflict — retried (5 attempts) |
| `DATA_CORRUPTION` | critical | no | Unrecoverable data problem — stop and investigate |

Retry budgets are configurable in `config/asx_index.json`
(`yahoo_max_attempts: 3`, `delta_max_attempts: 5`).

### Historical Backfill (`ops/backfill_replay.py`)

```powershell
# Dry-run first: prints the plan, coverage and gaps; writes nothing
python ops/backfill_replay.py --source yahoo --symbol ^AXJO `
  --start 2026-12-08T00:00:00Z --end 2026-12-08T06:00:00Z --dry-run

# Approved execute: needs an incident id; replays the interval into
# Silver (approved override only) and recomputes Gold fact, the
# affected Sydney days and MA5/MA20, gated per consumer
python ops/backfill_replay.py --source yahoo --symbol ^AXJO `
  --start 2026-12-08T00:00:00Z --end 2026-12-08T06:00:00Z `
  --execute --incident-id INC-123 --operator angela
```

The interval must be inside the source's retained range and contain at
least one source row; interior missing slots (holidays, shortened
sessions) are recorded as gaps, never fabricated. Re-running the same
interval is safe (idempotent Silver MERGE, stable replay id
`replay:<source>:<symbol>:<start>:<end>`). `--source kafka` replays
from the topic; `--source bronze` from the Bronze table. A re-published
bar carries `ingestion_mode: "replay"` and is stale in Silver unless
the backfill approval covers it.

### Checkpoint recovery (`ops/checkpoint_recovery.py`)

```powershell
# Inspect only: validates coverage and prints the rebuild plan
python ops/checkpoint_recovery.py --stream bronze `
  --old-checkpoint /Volumes/asx_dev/ops/checkpoints/bronze_kafka `
  --new-checkpoint /Volumes/asx_dev/ops/checkpoints/bronze_kafka_v2 `
  --start 2026-12-08T00:00:00Z --end 2026-12-08T06:00:00Z --incident-id INC-124

# Approved execute (the tool records the plan; the owning notebook/job
# starts the rebuilt stream with the new checkpoint and boundary)
python ops/checkpoint_recovery.py --stream bronze `
  --old-checkpoint /Volumes/asx_dev/ops/checkpoints/bronze_kafka `
  --new-checkpoint /Volumes/asx_dev/ops/checkpoints/bronze_kafka_v2 `
  --start 2026-12-08T00:00:00Z --end 2026-12-08T06:00:00Z `
  --incident-id INC-124 --approve --execute
```

The new checkpoint path must not exist yet and must differ from the old
one; the old checkpoint is never deleted or overwritten. Bronze rebuilds
start from Kafka offsets, Silver rebuilds from a Bronze Delta version.

### Partial Gold write / CDF gap

If a Gold consumer crashes between its target write and the cursor
update, re-run that consumer (or call `recover_gold_consumer`): it
re-reads the uncommitted CDF range and recomputes idempotently. A DQ
gate failure or a `CDF_GAP` leaves the cursor unmoved — fix the data
or plan an approved snapshot/rebuild; never jump the cursor to latest.

### Reviewed Delta restore (`ops/rollback_restore.py`)

```powershell
# Read-only impact analysis (history + affected consumers + rollback plan)
python ops/rollback_restore.py --table silver.asx_index_5m --version 42 `
  --incident-id INC-125

# Approved execute: writers must be paused first
python ops/rollback_restore.py --table silver.asx_index_5m --version 42 `
  --incident-id INC-125 --approve --writers-paused --execute
```

Only medallion tables may be restored, never Ops tables. After a
Silver restore, Gold CDF consumers pick it up on their next run; after
a Gold restore, re-derive the affected range with the backfill tool.
The rollback-of-rollback is restoring to the pre-restore version
(recorded in the plan).

### Common incidents

- **Bronze SASL auth failure** (`KAFKA_AUTH_CONFIG`): re-store the
  password in secret scope `asx-kafka`, key `sasl-password` (see the
  tracker — never paste it in chat); the producer env var
  `KAFKA_SASL_PASSWORD` must match the rotated value.
- **Streaming trigger error on Serverless**: ad-hoc runs use
  `mode=available_now`; deployed stream jobs are scheduled
  `available_now` micro-batches every 5 minutes (the workspace is
  serverless-only, so `continuous` cannot deploy).
- **Gold consumer stalled after a double correction in one window**:
  fixed in Phase 3 (CDF changes are deduped by business key); if a
  consumer still stalls, check its gate row in `ops.dq_gate_results`
  and re-run the consumer over the same CDF range.
- **A replayed bar overwrote a newer bar**: should not happen after
  the M3 fix — check the bar's `ingestion_mode` in Bronze; an
  approved backfill is the only path that supersedes offset
  precedence, and only for its approved keys.

## Operator monitoring runbook (Phase 6)

Monitoring reads the canonical Phase 3 classification and Phase 5
work-item states; it never implements a second transformation path
and never executes a backfill on its own. The Phase 6 tables
live in `asx_dev.ops` (`freshness_results`, `integrity_results`,
`reconciliation_results`, `alerts`, plus `monitoring_metrics` for
the persisted lateness/backlog aggregation); read-only queries are in
`sql/monitoring.sql`. The ASX calendar in `src/asx_index/monitoring.py`
covers 2026–2027 only and needs verification before relying on it
for a new year.

### Schedules (dev only)

- `asx_monitoring`: every 5 minutes, 10:00–15:55 Mon–Fri,
  Australia/Sydney (hours 10-15; the 16:00 run onwards would only
  record NOT_APPLICABLE after the 16:00 close). Runs
  `ops/freshness_checks.py` and `ops/pipeline_integrity_checks.py`
  as `spark_python_task`s. `max_concurrent_runs: 1`.
- `asx_eod_reconciliation`: 17:00 Mon–Fri, Australia/Sydney (after
  the 16:00 close and the 30-minute post-close grace). Runs
  `ops/recon_eod.py`. `max_concurrent_runs: 1`; it never overlaps the
  manual backfill job.
- `asx_historical_backfill` stays manual/unscheduled (Phase 5).

### Freshness (`ops/freshness_checks.py`)

Targets come from `config/data_slas.json`: Silver 5 minutes, Gold
fact 120 minutes, source grace 30 minutes. These are independent of
the 30-minute late-arrival classification in `config/asx_index.json`.

```bash
python -m ops.freshness_checks --catalog asx_dev
python -m ops.freshness_checks --catalog asx_dev --dataset silver
```

Exit 0 normally, 1 on STALE / ERROR / NO_DATA with a bar due, 2 on
a bad SLA file. Out-of-session checks are NOT_APPLICABLE, not stale.
Event lag (bar start vs due bar) and ingestion lag (last ingested vs
now) are reported separately so a source delay and a pipeline
backlog are distinguishable. A STALE result raises a SILVER_STALE /
GOLD_STALE alert (24-hour dedup).

### Integrity (`ops/pipeline_integrity_checks.py`)

```bash
python -m ops.pipeline_integrity_checks --catalog asx_dev
python -m ops.pipeline_integrity_checks --catalog asx_dev --stall-minutes 120
```

Exit 0 normally, 1 on any FAIL/ERROR, 2 on bad args. Checks: Kafka
offset continuity per partition (a gap below the Kafka retention
bound is reported as ambiguous, not certain loss); Silver/Gold
business-key uniqueness; per-consumer CDF stall (a caught-up cursor
is PASS even with no new input — no false alarm; a cursor ahead of
the Silver version is ERROR); Gold correction completeness for the
5 most recent COMPLETED work items (fact, affected Sydney-day
aggregate, corrected bar plus up to 19 following MA20 rows). The MA
leg is judged only for corrections completed at least one hourly MA
publication window (60 minutes) ago — a fresher correction skips
the MA leg until the next hourly MA run, so a legitimate backfill
never raises a false GOLD_CORRECTION_INCOMPLETE.
`fully_published_version` is the minimum committed CDF version only
when all three consumers are initialized and gated, otherwise
NOT_READY — check it in SQL, not by reading one consumer's cursor.
MA5/MA20 NULLs before 5/20 observed bars are warm-up values, not
failures; a daily row with `volume_data_complete = false` means some
contributing bar volume was NULL.

### EOD reconciliation (`ops/recon_eod.py`)

```bash
# Dry-run (default): validates the replay plan, writes the GAP row, no replay
python -m ops.recon_eod --catalog asx_dev --date 2026-12-09
# Approved execute: needs an incident id; replays only the uncovered bars
python -m ops.recon_eod --catalog asx_dev --date 2026-12-09 \
    --execute --incident-id INC-125 --operator angela
```

Exit 0 on OK / NOT_APPLICABLE / BACKFILLED, 1 on GAP / ERROR, 2 on
bad args. A normal full day expects 72 slots; an early-close day 50;
holidays are NOT_APPLICABLE. A missing bar already covered by an open
historical work item is not re-requested; a date older than 5 days
is GAP with no replay. BACKFILLED is recorded only after Silver and
Gold both verify after the replay — otherwise the status stays GAP
with the reason in the run log.

### Backlog and alerts

- Backlog: open = PENDING + APPROVED + RUNNING work items; the
  oldest pending age is in the HISTORICAL_BACKLOG_AGING alert
  (default threshold 24 hours). Counts are distinct business keys,
  never retries. Delay percentiles (p50/p95/p99) always carry their
  sample count.
- Alerts (`ops.alerts`): 13 types from plan §9 (PIPELINE_FAILED,
  SILVER_STALE, GOLD_STALE, KAFKA_OFFSET_GAP,
  DUPLICATE_BUSINESS_KEY, CDF_PROGRESS_STALLED, DQ_GATE_FAILED,
  EOD_GAP, HISTORICAL_BACKLOG_AGING, HISTORICAL_BACKFILL_FAILED,
  CORRECTION_CONFLICT, GOLD_CORRECTION_INCOMPLETE,
  SOURCE_HISTORY_UNAVAILABLE). One OPEN row per alert type/entity
  per 24 hours; a repeat increments `occurrence_count` and updates
  `last_seen_at` without moving `first_seen_at`. Acknowledge with
  `set_alert_status` (OPEN → ACKNOWLEDGED → RESOLVED); RESOLVED is
  terminal for that incident window. No alert executes a backfill —
  an alert is a row, and the backfill is always a separate approved
  operator action.
- Valid late data is counted operationally (normal / late-auto /
  historical-pending), never as a DQ failure.

### Common monitoring incidents

- **SILVER_STALE during the session**: check the producer (is it
  running every 5 minutes?), then Kafka (new messages after Bronze
  started?), then Bronze. A STALE outside 10:00–16:00 Sydney is a
  bug, not a real incident — the check should have been
  NOT_APPLICABLE.
- **KAFKA_OFFSET_GAP with ambiguous missing offsets**: check the
  Aiven topic retention (3 days on the free tier) before treating it
  as data loss; a confirmed gap inside the retained range needs the
  Phase 5 checkpoint-recovery tool.
- **CDF_PROGRESS_STALLED**: check the consumer's gate row in
  `ops.dq_gate_results` first — a failed gate blocks the cursor
  advance by design; fix the gate cause, do not force the cursor.
- **EOD_GAP after a replay**: the replay ran but Silver or Gold did
  not verify — check the replay run row in `ops.pipeline_runs` and
  the SOURCE_HISTORY_UNAVAILABLE / HISTORICAL_BACKFILL_FAILED
  alerts; do not re-run the replay blindly.

## Quickstart (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest tests/unit -q
ruff check src tests notebooks ops
```

## Prerequisites

- Python 3.11+ with a compatible PySpark runtime (local tests use PySpark 4.3.0).
- Kafka broker reachable from the machine running the producer; the local-dev
  bootstrap address defaults to `localhost:9092` (environment variable
  `KAFKA_BOOTSTRAP_SERVERS`). No credentials are stored in this repository.
- Databricks workspace access for `databricks bundle validate -t dev`
  (Phase 1 does not run this; it is blocked until workspace access is available).
- `yfinance` and `confluent-kafka` (runtime dependencies).

## Layout

See `docs/architecture.md` Section 11 for the repository tree. Shared logic lives
in `src/asx_index/`; notebooks in `notebooks/` are thin Databricks entrypoints;
operational entrypoints live in `ops/`.

## Deployment runbook (Phase 7)

> **Status: local part done; every step below that needs the
> Databricks workspace, the CLI, or GitHub settings is NOT DONE here,
> with its blocker stated.** Nothing in this runbook was executed
> from this VM — there is no Databricks CLI and no workspace access
> here, and the GitHub App cannot push workflow files.

### Done locally (DEP1/DEP2/DEP3/DEP5)

- **DEP1 inventory:** Phase 1–6 code, configs, DAB files, jobs, tests
  and Ops contracts inspected; blockers recorded in
  `docs/tracker.md` (no CLI/workspace, workflow push 403, secrets
  need Angela, bundle validate blocked, integration job pointed at
  a pytest file — now fixed).
- **DEP2 bundle:** `databricks.yml` is dev-only with an explicit
  stable root (`/Workspace/Users/<you>/.bundle/asx_index/dev`);
  `resources/asx_index.jobs.yml` runs every task on serverless
  compute — the workspace rejects job clusters (found 2026-12-10
  at deploy; `resources/cluster_policy.json` is an unused artifact)
  — with bundle-relative notebook/python paths (relative to
  `resources/`, so prefixed `../`). The backfill job stays
  unscheduled with a dry-run default. Dependencies are pinned in
  `requirements.txt` / `requirements-dev.txt` (except `delta-spark`,
  which is not installed locally — see the comment in the file).
- **DEP3 jobs:** Bronze/Silver run as scheduled `available_now`
  micro-batches every 5 minutes during the Sydney session
  (Serverless cannot run continuous triggers; checkpoints persist
  across runs); ad-hoc runs also default to `available_now`. Gold
  runs hourly with serialized fact/daily → MA consumers and
  independent CDF cursors; monitoring/EOD keep their Sydney/DST-aware
  schedules (Quartz: one of day-of-month / day-of-week must be `?`);
  the integration job now runs the real `ops/run_integration_test.py`
  smoke test (imports, config, 30m/24h routing, DQ separation,
  backfill authorisation, scratch-table write/read/drop, Ops tables,
  no-watermark guard) instead of a pytest file.
- **DEP5 CI regression tests:** `tests/unit/test_deployment.py`
  (bundle YAML contracts, AST-based no-watermark guard, entrypoint
  behaviour) plus the fixed vacuous watermark guard in
  `tests/unit/test_recovery.py`. The workflow change itself is a
  proposal in `docs/ci-cd-workflow-proposal.md` — it is not applied.

### Step 0 — Prerequisites (NOT DONE — needs Angela's workspace)

1. Install the Databricks CLI and authenticate:
   `databricks auth login --host https://dbc-8905f1f8-8da3.cloud.databricks.com`
   then confirm with `databricks auth describe`.
2. No cluster policy step: the workspace is serverless-only
   (found 2026-12-10 at deploy), so no policy is created and
   `resources/cluster_policy.json` is unused. Skip it.
3. Confirm the Step 1 infrastructure still exists: catalog
   `asx_dev`, schemas bronze/silver/gold/ops, S3
   `s3://databricks-stock-stream/asx_dev/`, storage credential
   `cred_asx_s3`, external location `el_asx_dev`, volumes
   `ops.checkpoints` / `ops.schemas`. Do not recreate them blindly.

### Step 1 — Validate the bundle (DEP4, NOT DONE — needs CLI)

```bash
databricks bundle validate -t dev
```

Must pass with no errors. Check the printed resource mapping lists
the 7 jobs below and that the notebook/python paths resolve against
the `resources/` folder (they are prefixed `../`). If validation
fails, stop: fix the YAML/variables/permissions and revalidate — do
not deploy around it.

### Step 2 — Manual dev deploy (DEP4, NOT DONE — needs workspace)

```bash
databricks bundle deploy -t dev
```

Record the commit SHA, the target (`dev`), the workspace root
(`/Workspace/Users/<you>/.bundle/asx_index/dev`) and the 7 job IDs
from the Jobs UI. Inspect in the UI: job definitions, schedules,
permissions. Confirm no unrelated UI-managed job was adopted or
changed — DAB does not automatically adopt arbitrary existing jobs,
so anything unexpected is a stop-and-investigate, not a deploy.

### Step 3 — GitHub secrets + protected environment (DEP6, NOT DONE)

See `docs/ci-cd-workflow-proposal.md` for the full instructions.
Short version: create repo secrets `DATABRICKS_HOST` and
`DATABRICKS_TOKEN` (names only — never paste values in chat);
create the protected environment `dev` in repo Settings →
Environments (restricted to `main`, optional required reviewer);
apply the workflow by pasting the proposal file into
`.github/workflows/ci-cd.yml` in the GitHub web UI and committing
to `main`. Blocker: Angela in GitHub settings + web UI.

### Step 4 — Run the integration job (DEP6, NOT DONE — needs deploy)

```bash
databricks bundle run -t dev asx_integration_test
```

`bundle run` waits for the job to reach a terminal state; a
submitted job is not a passing test. The run must print 8 `[PASS]`
lines and `integration test SUCCEEDED`, and write one
`ops.pipeline_runs` row. If the dry-run sub-check is skipped
("Bronze table not created yet"), start the Bronze stream job
first, then re-run this job.

### Step 5 — Approval-guard rehearsal (DEP7, NOT DONE — needs workspace)

1. In the Jobs UI, run `asx_historical_backfill` with its default
   parameters: it must dry-run, print the plan, and write nothing —
   verify Silver/Gold row counts are unchanged.
2. Attempt an unapproved execute (run
   `ops/backfill_replay.py --execute` without `--incident-id` from
   a notebook or job run): it must be rejected with exit code 2.
   The integration job already asserts this; rehearse it manually
   too, and record the result.
3. Confirm a version tag does not trigger a deploy: the workflow
   triggers only on pushes to `main` and PRs to `main`.
4. Confirm the CI identity cannot silently run a real backfill:
   no workflow step invokes `asx_historical_backfill`, and the
   backfill job itself still requires `--execute` + `--incident-id`.

### Step 6 — Rollback and drift (DEP7, NOT DONE — needs workspace)

- **Code rollback:** `git checkout <known-good commit SHA>` then
  `databricks bundle deploy -t dev`; record the SHA. Keep the
  known-good SHA in the tracker before every deploy.
- **Data rollback is separate:** redeploying code does NOT restore
  Delta tables, rewind CDF cursors or repair a checkpoint. Use
  `ops/rollback_restore.py` (reviewed, approval-controlled) or the
  Phase 5 CDF recovery — never a bare `RESTORE` or checkpoint
  deletion.
- **Drift:** if a job was changed in the UI, reconcile the change
  into Git (`resources/asx_index.jobs.yml`) before the next deploy.
  Never change the deployment root to hide a partial failure.

### Step 7 — End-to-end release rehearsal (DEP8, NOT DONE)

Do this during ASX market hours (10:00–16:00 Sydney), in order:

1. Start `asx_bronze_stream`; run the producer `--once` locally;
   verify `asx_dev.bronze.kafka_asx_index` count > 0.
2. Start `asx_silver_stream`; verify the Silver row, `dq_results`
   and the per-consumer CDF cursors in `ops.watermarks`.
3. Run `asx_gold_batch`; verify fact/daily/MA rows, gate PASS rows
   and cursor advances.
4. Late correction: republish one changed bar (higher Kafka
   offset) → Silver updates, Gold fact/daily/MA correct.
5. Valid >24h bar → a historical work item, not quarantine.
6. Approved isolated backfill (dry-run first, then `--execute` +
   incident id) → Silver/Gold corrected, gates PASS, a second
   execute of the same interval lands in the same state.
7. Monitoring/EOD run without auto-running a backfill; alerts fire
   as expected.
8. Record: commit SHA, job/run IDs, Delta versions, before/after
   counts, and any blockers in `docs/tracker.md`.

### Job resource keys (for `databricks bundle run -t dev <key>`)

| Resource key | What it does | Schedule |
|---|---|---|
| `asx_bronze_stream` | Kafka → Bronze stream | Continuous (deployed) |
| `asx_silver_stream` | Bronze → Silver stream | Continuous (deployed) |
| `asx_gold_batch` | Hourly Gold fact/daily/MA (serialized) | Hourly, Australia/Sydney |
| `asx_monitoring` | Freshness / integrity / alerts | Every 5 min, 10:00–15:55 Mon–Fri, Australia/Sydney |
| `asx_eod_reconciliation` | After-close session reconciliation | 17:00 Mon–Fri, Australia/Sydney |
| `asx_historical_backfill` | Manual, dry-run-first backfill | **None — manual only** |
| `asx_integration_test` | Deployment smoke test | On deploy / manual |

## Iceberg multi-engine mirror (Gold daily, planned)

Gold stays Delta in Databricks (single writer). After EOD
reconciliation passes, `ops/publish_iceberg_mirror.py` republishes
the most recent 5 trading days of `gold.agg_daily_asx_index` as a
native Apache Iceberg table on S3 registered in AWS Glue
(`asx_gold.agg_daily_asx_index`), so Snowflake and Athena read the
same table read-only. Design, IAM and rollout steps:
`docs/iceberg-multi-engine.md`. Publisher dependencies are separate:
`requirements-iceberg.txt`.
