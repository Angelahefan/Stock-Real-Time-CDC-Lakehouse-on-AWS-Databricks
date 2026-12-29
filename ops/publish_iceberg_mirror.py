"""Publish Gold daily aggregates to the Iceberg mirror (Glue catalog).

Runs in GitHub Actions after EOD reconciliation (see
docs/iceberg-multi-engine.md). Reads Gold through the Databricks SQL
Statement Execution API with a dedicated small-scope token, writes
native Iceberg via PyIceberg to S3 registered in AWS Glue, so
Snowflake and Athena read the same table Databricks writes.

Environment (production):
    DATABRICKS_HOST          workspace URL
    DATABRICKS_TOKEN         dedicated publish token (SQL scope)
    DATABRICKS_WAREHOUSE_ID  SQL warehouse for the read queries
    AWS_REGION               ap-southeast-2 (OIDC role assumed by CI)

Sandbox mode (no cloud): --catalog-type sql with a local warehouse
and --source-json pointing at a fixture file; used by the local
end-to-end check, never by the scheduled workflow.

Usage:
    python -m ops.publish_iceberg_mirror --catalog-type glue
    python -m ops.publish_iceberg_mirror --catalog-type glue \
        --start 2026-12-01 --end 2026-12-24
"""

import argparse
import json
import os
import sys
import urllib.request
from datetime import date
from pathlib import Path
from typing import Any


def _repo_root() -> Path:
    for candidate in (Path.cwd(), *Path.cwd().parents):
        if (candidate / "src" / "asx_index").is_dir():
            return candidate
    return Path.cwd()


sys.path.insert(0, str(_repo_root() / "src"))

from asx_index.iceberg_mirror import PyIcebergMirror
from asx_index.iceberg_publish import (
    DEFAULT_WINDOW_DAYS,
    GOLD_DAILY_COLUMNS,
    PublishWindow,
    publish,
    row_from_mapping,
)
from asx_index.ops import exit_with_code

MIRROR_LOCATION = (
    "s3://databricks-stock-stream/iceberg/asx/gold/agg_daily_asx_index"
)
GLUE_REGION = "ap-southeast-2"


class DatabricksSqlSource:
    """GoldSource port over the SQL Statement Execution API."""

    def __init__(self, host: str, token: str, warehouse_id: str,
                 catalog: str = "asx_dev") -> None:
        self._host = host.rstrip("/")
        self._token = token
        self._warehouse_id = warehouse_id
        self._catalog = catalog

    def _query(self, statement: str) -> list[dict[str, Any]]:
        body = json.dumps({
            "warehouse_id": self._warehouse_id,
            "statement": statement,
            "wait_timeout": "50s",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }).encode()
        request = urllib.request.Request(
            f"{self._host}/api/2.0/sql/statements",
            data=body,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=120) as response:
            payload = json.loads(response.read())
        state = payload.get("status", {}).get("state")
        if state != "SUCCEEDED":
            raise RuntimeError(f"SQL statement {state}: {payload}")
        columns = [
            c["name"] for c in payload["manifest"]["schema"]["columns"]
        ]
        return [
            dict(zip(columns, row, strict=True))
            for row in payload.get("result", {}).get("data_array", [])
        ]

    def gold_dates(self) -> list[date]:
        rows = self._query(
            f"SELECT DISTINCT trading_date FROM "
            f"{self._catalog}.gold.agg_daily_asx_index "
            f"ORDER BY trading_date"
        )
        return [date.fromisoformat(str(r["trading_date"])[:10]) for r in rows]

    def recon_statuses(self, dates: list[date]) -> dict[date, str]:
        if not dates:
            return {}
        wanted = ", ".join(f"DATE '{d.isoformat()}'" for d in dates)
        rows = self._query(
            "SELECT trading_date_sydney, status, checked_at FROM "
            f"{self._catalog}.ops.reconciliation_results "
            f"WHERE trading_date_sydney IN ({wanted}) "
            "ORDER BY checked_at"
        )
        # Latest checked_at wins per date (rows arrive oldest first).
        return {
            date.fromisoformat(str(r["trading_date_sydney"])[:10]): r["status"]
            for r in rows
        }

    def gold_rows(self, window: PublishWindow):
        columns = ", ".join(GOLD_DAILY_COLUMNS)
        rows = self._query(
            f"SELECT {columns} FROM "
            f"{self._catalog}.gold.agg_daily_asx_index "
            f"WHERE trading_date BETWEEN DATE '{window.start.isoformat()}' "
            f"AND DATE '{window.end.isoformat()}' "
            "ORDER BY trading_date, symbol"
        )
        return [row_from_mapping(r) for r in rows]

    def record(self, record: dict[str, Any]) -> None:
        """RunLog port: append to ops.iceberg_publish_runs."""
        def lit(value: Any) -> str:
            if value is None:
                return "NULL"
            if isinstance(value, (int, float)):
                return str(value)
            text = str(value).replace("'", "''")
            return f"'{text}'"

        self._query(
            f"INSERT INTO {self._catalog}.ops.iceberg_publish_runs "
            "(run_id, started_at, finished_at, status, window_start, "
            "window_end, rows_published, snapshot_id, error_message) "
            "VALUES ("
            f"{lit(record['run_id'])}, "
            f"TIMESTAMP '{record['started_at'].isoformat()}', "
            f"TIMESTAMP '{record['finished_at'].isoformat()}', "
            f"{lit(record['status'])}, "
            f"{lit(record['window_start'])}, "
            f"{lit(record['window_end'])}, "
            f"{lit(record['rows_published'])}, "
            f"{lit(record['snapshot_id'])}, "
            f"{lit(record['error_message'])})"
        )


class JsonFixtureSource:
    """Sandbox-only GoldSource reading a local JSON fixture."""

    def __init__(self, path: Path) -> None:
        payload = json.loads(path.read_text())
        self._rows = [row_from_mapping(r) for r in payload["gold_rows"]]
        self._recon = {
            date.fromisoformat(k): v
            for k, v in payload.get("recon_statuses", {}).items()
        }
        self.records: list[dict[str, Any]] = []

    def gold_dates(self) -> list[date]:
        return sorted({r.trading_date for r in self._rows})

    def recon_statuses(self, dates: list[date]) -> dict[date, str]:
        return {d: self._recon[d] for d in dates if d in self._recon}

    def gold_rows(self, window: PublishWindow):
        return [r for r in self._rows if r.trading_date in window.dates]

    def record(self, record: dict[str, Any]) -> None:
        self.records.append(record)


def _load_catalog(args: argparse.Namespace):
    from pyiceberg.catalog import load_catalog

    if args.catalog_type == "glue":
        return load_catalog(
            "glue",
            type="glue", region_name=os.environ.get("AWS_REGION", GLUE_REGION), warehouse=MIRROR_LOCATION.rsplit("/", 2)[0],
        )
    return load_catalog(
        "sandbox",
        type="sql", uri=f"sqlite:///{args.sandbox_dir}/catalog.db", warehouse=f"file://{args.sandbox_dir}/warehouse",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog-type", choices=("glue", "sql"),
                        default="glue")
    parser.add_argument("--window-days", type=int,
                        default=DEFAULT_WINDOW_DAYS)
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--source-json", type=Path,
                        help="sandbox fixture; implies no Databricks")
    parser.add_argument("--sandbox-dir", type=Path,
                        default=Path("/tmp/asx-iceberg-sandbox"))
    args = parser.parse_args(argv)

    if args.source_json:
        source: Any = JsonFixtureSource(args.source_json)
        run_log = source
    else:
        source = DatabricksSqlSource(
            host=os.environ["DATABRICKS_HOST"],
            token=os.environ["DATABRICKS_TOKEN"],
            warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"],
        )
        run_log = source

    if args.catalog_type == "sql":
        args.sandbox_dir.mkdir(parents=True, exist_ok=True)
    mirror = PyIcebergMirror(
        _load_catalog(args),
        location=MIRROR_LOCATION if args.catalog_type == "glue" else None,
    )
    result = publish(
        source,
        mirror,
        window_days=args.window_days,
        start=args.start,
        end=args.end,
        run_log=run_log,
    )
    print(
        f"published {result.rows_published} rows "
        f"{result.window.start}..{result.window.end} "
        f"snapshot={result.snapshot_id} run_id={result.run_id}"
    )
    return 0


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
