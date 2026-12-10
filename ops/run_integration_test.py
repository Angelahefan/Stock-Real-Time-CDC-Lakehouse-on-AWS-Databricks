"""Isolated deployment smoke test (Phase 7, DEP3).

Run by the ``asx_integration_test`` Databricks Job after a dev bundle
deploy. Verifies, on real job compute with real Spark, that the
deployed bundle is healthy — without touching business tables,
checkpoints or Kafka:

- imports: the shared ``asx_index`` package imports from the bundle;
- late-arrival config: 30 minutes / 24 hours / backfill enabled
  (plan §4.2 deployment check);
- routing boundaries: exactly 30m effective is normal, just over 30m
  is automatic-late, exactly 24h effective is automatic, just over
  24h is historical-pending;
- DQ separation: a valid >24h bar is historical-pending, never a DQ
  failure for age alone;
- backfill authorisation: a Bronze dry-run over the last 2 hours
  writes nothing (exit 0); ``--execute`` without ``--incident-id``
  is rejected (exit 2). If the Bronze table does not exist yet (the
  streams have not run), the dry-run sub-check is skipped and
  recorded as such — re-run this job after the Bronze stream has
  created its table;
- catalog write access: one scratch table in an isolated test schema
  (created, written, read back, dropped unless ``--keep``);
- Ops tables present: the 11 Phase 3–6 Ops tables exist in the
  catalog;
- no-watermark guard: no ``.withWatermark()`` in ``src/``,
  ``notebooks/`` or ``ops/``.

Writes exactly one ``ops.pipeline_runs`` row for itself (audit
trail) via ``safe_log_run``, so a logging failure never masks the
result. Exit 0 only when every check passes; 1 otherwise; 2 on bad
arguments.

The full Kafka -> Bronze -> Silver -> Gold trace, duplicate/replay
idempotency, CDF cursor crash/retry and approved isolated backfill
are the manual DEP8 rehearsal in the README runbook, not this job.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any


# Allow running from the repo root (Databricks bundle root or local
# clone) or from ops/ itself: walk up from cwd to the ancestor that
# holds src/asx_index, mirroring the notebooks' repo-root import fix.
def _repo_root() -> Path:
    for candidate in (Path.cwd(), *Path.cwd().parents):
        if (candidate / "src" / "asx_index").is_dir():
            return candidate
    return Path.cwd()


sys.path.insert(0, str(_repo_root() / "src"))
# The ops/ directory itself, derived from the repo root walk-up —
# NOT from __file__: Databricks serverless spark_python_task runs
# the script via exec(), where __file__ is not defined (the deployed
# integration-test job failed on this 2026-12-10 with NameError).
sys.path.insert(0, str(_repo_root() / "ops"))

import backfill_replay

from asx_index.config import load_config
from asx_index.dq import DISPOSITION_VALID, default_rules, evaluate_record
from asx_index.ops import exit_with_code, safe_log_run
from asx_index.tables import (
    AUTOMATIC_LATE,
    HISTORICAL_PENDING,
    NORMAL,
    SOURCE_LAG_ALLOWANCE_MINUTES,
    classify_arrival,
)

EXPECTED_OPS_TABLES = (
    "pipeline_runs",
    "watermarks",
    "historical_work_items",
    "quarantine",
    "dq_results",
    "dq_gate_results",
    "freshness_results",
    "integrity_results",
    "reconciliation_results",
    "alerts",
    "monitoring_metrics",
)

# A fixed bar used by the pure-logic checks (a Monday session bar).
_CHECK_BAR_TS = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-integration-test").getOrCreate()


def _row_value(row: Any, key: str, index: int) -> Any:
    """Read one column from a Spark Row or a dict-like test row."""
    try:
        return row[key]
    except (KeyError, TypeError, IndexError):
        return row[index]


def _check_imports() -> dict[str, Any]:
    """The shared package imports from the deployed bundle."""
    try:
        from asx_index import dq, monitoring, ops, parse, recovery, schema, tables

        callables = (
            tables.merge_silver,
            tables.classify_arrival,
            tables.apply_gold_fact,
            dq.evaluate_record,
            recovery.execute_backfill,
            ops.log_run,
            parse.parse_bar,
        )
        assert all(callable(fn) for fn in callables)
        modules = (dq, monitoring, ops, parse, recovery, schema, tables)
        return {
            "name": "imports",
            "ok": True,
            "detail": f"{len(modules)} asx_index modules import; "
            f"{len(callables)} entry functions present",
        }
    except Exception as exc:  # noqa: BLE001 - report, do not crash
        return {"name": "imports", "ok": False, "detail": f"import failed: {exc}"}


def _check_late_arrival_config(config_path: Path) -> dict[str, Any]:
    """Plan §4.2 deployment check: 30 minutes / 24 hours / enabled."""
    try:
        cfg = load_config(config_path)
    except Exception as exc:  # noqa: BLE001 - report, do not crash
        return {
            "name": "late_arrival_config",
            "ok": False,
            "detail": f"config unreadable: {exc}",
        }
    ok = (
        cfg["streaming_lateness_minutes"] == 30
        and cfg["automatic_late_processing_hours"] == 24
        and cfg["historical_backfill_enabled"] is True
    )
    return {
        "name": "late_arrival_config",
        "ok": ok,
        "detail": "streaming_lateness_minutes="
        f"{cfg['streaming_lateness_minutes']}, "
        "automatic_late_processing_hours="
        f"{cfg['automatic_late_processing_hours']}, "
        f"historical_backfill_enabled={cfg['historical_backfill_enabled']}",
    }


def _check_routing_boundaries(cfg: dict[str, Any]) -> dict[str, Any]:
    """Exactly-30m / just-over-30m / exactly-24h / just-over-24h."""
    bar = _CHECK_BAR_TS
    allowance = SOURCE_LAG_ALLOWANCE_MINUTES
    cases = (
        ("exactly 30m effective", bar + timedelta(minutes=30 + allowance), NORMAL),
        ("just over 30m effective", bar + timedelta(minutes=31 + allowance), AUTOMATIC_LATE),
        ("exactly 24h effective", bar + timedelta(hours=24, minutes=allowance), AUTOMATIC_LATE),
        ("just over 24h effective", bar + timedelta(hours=24, minutes=allowance + 1), HISTORICAL_PENDING),
    )
    got = []
    for label, arrival, expected in cases:
        actual = classify_arrival(
            bar,
            arrival,
            classification_minutes=cfg["streaming_lateness_minutes"],
            automatic_late_processing_hours=cfg["automatic_late_processing_hours"],
            source_lag_allowance_minutes=allowance,
        ).category
        got.append(f"{label}={actual}")
        if actual != expected:
            return {
                "name": "routing_boundaries",
                "ok": False,
                "detail": f"{label}: expected {expected}, got {actual}",
            }
    return {
        "name": "routing_boundaries",
        "ok": True,
        "detail": "; ".join(got),
    }


def _check_dq_separation(cfg: dict[str, Any]) -> dict[str, Any]:
    """A valid >24h bar is historical-pending, never a DQ failure."""
    bar = _CHECK_BAR_TS
    arrival = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)  # >24h after the bar
    record = {
        "symbol": "^AXJO",
        "bar_ts": "2026-12-07T23:00:00Z",
        "open": 8500.0,
        "high": 8510.0,
        "low": 8495.0,
        "close": 8505.0,
        "volume": 123456,
    }
    evaluation = evaluate_record(record, default_rules())
    category = classify_arrival(
        bar,
        arrival,
        classification_minutes=cfg["streaming_lateness_minutes"],
        automatic_late_processing_hours=cfg["automatic_late_processing_hours"],
        source_lag_allowance_minutes=SOURCE_LAG_ALLOWANCE_MINUTES,
    ).category
    ok = (
        evaluation.disposition == DISPOSITION_VALID
        and category == HISTORICAL_PENDING
    )
    return {
        "name": "dq_separation",
        "ok": ok,
        "detail": f"DQ disposition={evaluation.disposition}, "
        f"arrival category={category} (expected valid / historical_pending)",
    }


def _dry_run_interval(now: datetime) -> tuple[str, str]:
    """Last 2 hours, floored to 5-minute boundaries, as ISO-8601 UTC."""
    end = now.astimezone(UTC).replace(second=0, microsecond=0)
    end -= timedelta(minutes=end.minute % 5)
    start = end - timedelta(hours=2)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    return start.strftime(fmt), end.strftime(fmt)


def _bronze_table_exists(spark: Any, catalog: str) -> bool:
    rows = spark.sql(f"SHOW TABLES IN {catalog}.bronze").collect()
    return any(
        _row_value(row, "tableName", 1) == "kafka_asx_index" for row in rows
    )


def _check_backfill_authorization(spark: Any, catalog: str) -> dict[str, Any]:
    """Dry-run writes nothing; unapproved execute is rejected (exit 2)."""
    if not _bronze_table_exists(spark, catalog):
        # The streams have not run yet, so there is no Bronze table to
        # dry-run against. The authorisation property (unapproved
        # execute rejected) is still verified below; re-run this job
        # after the Bronze stream has created its table.
        detail = "dry-run skipped: bronze.kafka_asx_index not created yet"
    else:
        start, end = _dry_run_interval(datetime.now(UTC))
        rc = backfill_replay.main(
            [
                "--catalog",
                catalog,
                "--source",
                "bronze",
                "--start",
                start,
                "--end",
                end,
                "--dry-run",
            ]
        )
        if rc != 0:
            return {
                "name": "backfill_authorization",
                "ok": False,
                "detail": f"Bronze dry-run returned {rc}, expected 0",
            }
        detail = f"Bronze dry-run {start}..{end} returned 0 (writes: none)"
    try:
        backfill_replay.main(
            [
                "--catalog",
                catalog,
                "--source",
                "bronze",
                "--start",
                "2026-12-01T00:00:00Z",
                "--end",
                "2026-12-02T00:00:00Z",
                "--execute",
            ]
        )
    except SystemExit as exc:
        if exc.code == 2:
            return {
                "name": "backfill_authorization",
                "ok": True,
                "detail": detail + "; unapproved --execute rejected (exit 2)",
            }
        return {
            "name": "backfill_authorization",
            "ok": False,
            "detail": f"unapproved --execute exited {exc.code}, expected 2",
        }
    return {
        "name": "backfill_authorization",
        "ok": False,
        "detail": "unapproved --execute was NOT rejected (expected exit 2)",
    }


def _check_catalog_write_access(
    spark: Any, catalog: str, test_schema: str, *, keep: bool
) -> dict[str, Any]:
    """One scratch table in an isolated test schema, then dropped."""
    table = f"{catalog}.{test_schema}.smoke_test"
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{test_schema}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} "
            "(check_name STRING, checked_at TIMESTAMP) USING DELTA"
        )
        spark.sql(
            f"INSERT INTO {table} VALUES "
            "('run_integration_test', current_timestamp())"
        )
        rows = spark.sql(f"SELECT COUNT(*) AS n FROM {table}").collect()
        count = _row_value(rows[0], "n", 0) if rows else None
        if count != 1:
            return {
                "name": "catalog_write_access",
                "ok": False,
                "detail": f"scratch table row count={count}, expected 1",
            }
    except Exception as exc:  # noqa: BLE001 - report, do not crash
        return {
            "name": "catalog_write_access",
            "ok": False,
            "detail": f"scratch table write/read failed: {exc}",
        }
    finally:
        if not keep:
            try:
                spark.sql(f"DROP TABLE IF EXISTS {table}")
            except Exception:  # noqa: BLE001, S110 - cleanup best effort
                pass
    return {
        "name": "catalog_write_access",
        "ok": True,
        "detail": f"scratch table {table} wrote and read back 1 row"
        + (" (kept)" if keep else " (dropped)"),
    }


def _check_ops_tables_present(spark: Any, catalog: str) -> dict[str, Any]:
    """The 11 Phase 3–6 Ops tables exist in the catalog."""
    rows = spark.sql(f"SHOW TABLES IN {catalog}.ops").collect()
    present = {_row_value(row, "tableName", 1) for row in rows}
    missing = [t for t in EXPECTED_OPS_TABLES if t not in present]
    if missing:
        return {
            "name": "ops_tables_present",
            "ok": False,
            "detail": f"missing Ops tables: {', '.join(missing)}",
        }
    return {
        "name": "ops_tables_present",
        "ok": True,
        "detail": f"all {len(EXPECTED_OPS_TABLES)} Ops tables present",
    }


def _check_no_watermark_guard(repo_root: Path) -> dict[str, Any]:
    """No .withWatermark() call in src/, notebooks/ or ops/ (DEP5).

    AST-based: only a real ``.withWatermark(...)`` attribute call
    counts. Documentation mentions (docstrings/comments) do not —
    ``tables.py`` and ``silver_events.py`` legitimately document that
    Silver must NOT use a watermark, and this entrypoint's own
    docstring names the guard.
    """
    import ast

    scanned = 0
    for sub in ("src/asx_index", "notebooks", "ops"):
        for path in (repo_root / sub).glob("*.py"):
            scanned += 1
            try:
                tree = ast.parse(path.read_text(encoding="utf-8"))
            except SyntaxError as exc:
                return {
                    "name": "no_watermark_guard",
                    "ok": False,
                    "detail": f"{path} does not parse: {exc}",
                }
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute) and (
                    node.attr == "withWatermark"
                ):
                    return {
                        "name": "no_watermark_guard",
                        "ok": False,
                        "detail": f".withWatermark() call in {path}",
                    }
    return {
        "name": "no_watermark_guard",
        "ok": True,
        "detail": f"scanned {scanned} Python files, no .withWatermark() call",
    }


def run_checks(
    spark: Any,
    *,
    catalog: str,
    test_schema: str,
    config_path: Path,
    keep: bool,
) -> list[dict[str, Any]]:
    """Run every check in order; never raise for a failed check."""
    results: list[dict[str, Any]] = []
    results.append(_check_imports())
    cfg_result = _check_late_arrival_config(config_path)
    results.append(cfg_result)
    if cfg_result["ok"]:
        try:
            cfg = load_config(config_path)
        except Exception as exc:  # noqa: BLE001 - config already failed
            cfg = {}
            results.append(
                {
                    "name": "routing_boundaries",
                    "ok": False,
                    "detail": f"config unreadable: {exc}",
                }
            )
        else:
            results.append(_check_routing_boundaries(cfg))
            results.append(_check_dq_separation(cfg))
    else:
        results.append(
            {
                "name": "routing_boundaries",
                "ok": False,
                "detail": "skipped: late-arrival config check failed",
            }
        )
        results.append(
            {
                "name": "dq_separation",
                "ok": False,
                "detail": "skipped: late-arrival config check failed",
            }
        )
    results.append(_check_backfill_authorization(spark, catalog))
    results.append(
        _check_catalog_write_access(spark, catalog, test_schema, keep=keep)
    )
    results.append(_check_ops_tables_present(spark, catalog))
    results.append(_check_no_watermark_guard(_repo_root()))
    return results


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns a process exit code (0 ok, 1 failed, 2 args)."""
    parser = argparse.ArgumentParser(
        description="Isolated deployment smoke test for the ASX dev "
        "bundle: imports, config, routing, DQ separation, backfill "
        "authorisation, catalog write access, Ops tables, watermark guard."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument(
        "--test-schema",
        default="integration_test",
        help="Isolated schema for the scratch table (default: %(default)s).",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to config/asx_index.json "
        "(default: <repo root>/config/asx_index.json).",
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="Keep the scratch table for debugging instead of dropping it.",
    )
    args = parser.parse_args(argv)
    config_path = (
        Path(args.config)
        if args.config
        else _repo_root() / "config" / "asx_index.json"
    )

    started = datetime.now(UTC)
    spark = _get_spark()
    try:
        results = run_checks(
            spark,
            catalog=args.catalog,
            test_schema=args.test_schema,
            config_path=config_path,
            keep=args.keep,
        )
    except Exception as exc:  # noqa: BLE001 - surface any failure visibly
        print(f"Integration test crashed: {exc}", file=sys.stderr)
        safe_log_run(
            spark,
            args.catalog,
            "asx_index",
            "integration_test",
            "FAILED",
            started,
            ended_at=datetime.now(UTC),
            error=str(exc)[:500],
            details="integration test crashed before completing its checks",
        )
        return 1

    failed = [r for r in results if not r["ok"]]
    status = "SUCCEEDED" if not failed else "FAILED"
    for result in results:
        mark = "PASS" if result["ok"] else "FAIL"
        print(f"[{mark}] {result['name']}: {result['detail']}")
    print(f"integration test {status}: {len(results) - len(failed)}/"
          f"{len(results)} checks passed")
    safe_log_run(
        spark,
        args.catalog,
        "asx_index",
        "integration_test",
        status,
        started,
        ended_at=datetime.now(UTC),
        rows_in=len(results),
        rows_out=len(results) - len(failed),
        rows_rejected=len(failed),
        details="; ".join(
            f"{r['name']}={'PASS' if r['ok'] else 'FAIL'}" for r in results
        ),
    )
    return 0 if not failed else 1


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
