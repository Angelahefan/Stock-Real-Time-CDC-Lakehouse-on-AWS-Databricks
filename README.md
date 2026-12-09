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
