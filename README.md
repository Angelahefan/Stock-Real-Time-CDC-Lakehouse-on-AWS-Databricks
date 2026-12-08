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
- **Step 2 / Phase 2 — not started:** ingestion (`src/ingestion/intraday_index_ingest.py`)
  is a stub to be regenerated in Phase 2. Do not run it yet.
- **Phase 1 — in progress:** project skeleton only (folders, config, schema,
  interface stubs, tests). No business logic is implemented yet.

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
