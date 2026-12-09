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
  ad-hoc runs with jobs pinning `continuous`, shaded JAAS login module,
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
  an approved override. Local checks pass: `pytest` 230 passed /
  1 skipped, `ruff` clean. The opt-in integration test is
  `tests/integration/test_recovery_on_databricks.py`; see the
  [operator recovery runbook](#operator-recovery-runbook-phase-5).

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
  `mode=available_now`; deployed jobs pin `mode: continuous` in
  `resources/asx_index.jobs.yml`.
- **Gold consumer stalled after a double correction in one window**:
  fixed in Phase 3 (CDF changes are deduped by business key); if a
  consumer still stalls, check its gate row in `ops.dq_gate_results`
  and re-run the consumer over the same CDF range.
- **A replayed bar overwrote a newer bar**: should not happen after
  the M3 fix — check the bar's `ingestion_mode` in Bronze; an
  approved backfill is the only path that supersedes offset
  precedence, and only for its approved keys.

## Quickstart (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest tests/unit -q
ruff check src tests/unit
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
