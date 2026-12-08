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
  stubs, tests). Local checks pass: `pytest` 48 passed / 3 skipped, `ruff`
  clean. `databricks bundle validate -t dev` is still blocked (no
  Databricks CLI / workspace access here).
- **Phase 2 — implemented locally, not yet pushed:** ingestion
  (`src/ingestion/intraday_index_ingest.py`) fetches real `^AXJO` 5-minute
  bars via `yfinance` and publishes deterministic JSON to Kafka topic
  `asx_index_5m` (key `symbol|bar_ts`, UTC ISO bar start). Live dry-run
  verified against Yahoo (53 bars on 2026-12-08). Live Kafka round-trip is
  **blocked**: no broker is reachable at `localhost:9092` on the dev VM
  (see `tests/integration/test_ingestion_kafka.py`, opt-in with
  `ASX_KAFKA_INTEGRATION=1`).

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
