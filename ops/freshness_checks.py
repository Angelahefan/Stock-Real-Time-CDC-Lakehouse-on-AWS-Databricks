"""Phase 6: market-session-aware freshness checks (M3).

Reads the latest Silver/Gold event and ingestion timestamps, evaluates
them against the planned SLAs in ``config/data_slas.json`` (Silver 5
minutes, Gold fact 120 minutes), writes one row per dataset to
``ops.freshness_results`` and raises a deduplicated alert on a breach.

Rules (plan §5, ADR-005 §6.9):
- Outside the session (before open, after close, non-trading day):
  NOT_APPLICABLE, never stale.
- In session with no event: NO_DATA. Before the first bar of the day
  is due that is expected, not a breach; once a bar is due it alerts
  like STALE.
- Event time and ingestion time are tracked separately: the status is
  event-time currency; ingestion lag is reported alongside it.
- Exit code 0 normally, 1 when a dataset is STALE (or NO_DATA with a
  bar due), so the job fails loudly instead of silently recording it.

Usage (Databricks job / spark-submit):
    python -m ops.freshness_checks --catalog asx_dev
    python -m ops.freshness_checks --catalog asx_dev --dataset silver
"""

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


# Allow running from the repo root (Databricks Git folder or local
# clone) or from ops/ itself: walk up from cwd to the ancestor that
# holds src/asx_index, mirroring the notebooks' repo-root import fix.
def _repo_root() -> Path:
    for candidate in (Path.cwd(), *Path.cwd().parents):
        if (candidate / "src" / "asx_index").is_dir():
            return candidate
    return Path.cwd()


sys.path.insert(0, str(_repo_root() / "src"))

from asx_index.monitoring import (
    NO_DATA,
    STALE,
    evaluate_alerts,
    evaluate_freshness,
    load_slas,
)
from asx_index.ops import (
    ensure_monitoring_tables,
    log_run,
    raise_alert,
    run_duration_ms,
    safe_log_run,
    write_freshness_result,
)

SILVER_DATASET = "silver_asx_index_5m"
GOLD_DATASET = "gold_fact_asx_index_5m"


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-freshness-checks").getOrCreate()


def _read_silver_timestamps(spark: Any, catalog: str) -> tuple[Any, Any]:
    """Latest Silver event and ingestion timestamps (or None, None)."""
    rows = spark.sql(
        f"""SELECT MAX(bar_ts) AS last_event,
                   MAX(ingested_at) AS last_ingested
            FROM {catalog}.silver.asx_index_5m"""
    ).collect()
    if not rows:
        return None, None
    return rows[0]["last_event"], rows[0]["last_ingested"]


def _read_gold_timestamps(spark: Any, catalog: str) -> tuple[Any, Any]:
    """Latest Gold fact event time and last publication time.

    The fact table has no ingestion column, so the last publication
    time is the ``gold_fact`` consumer's watermark update time.
    """
    rows = spark.sql(
        f"""SELECT MAX(bar_ts) AS last_event
            FROM {catalog}.gold.fact_asx_index_5m"""
    ).collect()
    last_event = rows[0]["last_event"] if rows else None
    marks = spark.sql(
        f"""SELECT MAX(updated_at) AS last_published
            FROM {catalog}.ops.watermarks
            WHERE consumer_name = 'gold_fact'"""
    ).collect()
    last_published = marks[0]["last_published"] if marks else None
    return last_event, last_published


def run_freshness_checks(
    spark: Any,
    catalog: str,
    slas: Any,
    datasets: list[str],
    *,
    now: datetime | None = None,
    run_id: str | None = None,
) -> list[dict[str, Any]]:
    """Evaluate freshness for each dataset and persist the results.

    Returns one result dict per dataset with the outcome status.
    A failure reading one dataset is recorded as ERROR for that
    dataset and the run continues with the others.
    """
    checked_at = now or datetime.now(UTC)
    results: list[dict[str, Any]] = []
    for dataset in datasets:
        started = datetime.now(UTC)
        try:
            if dataset == SILVER_DATASET:
                last_event, last_ingested = _read_silver_timestamps(
                    spark, catalog
                )
            else:
                last_event, last_ingested = _read_gold_timestamps(
                    spark, catalog
                )
            outcome = evaluate_freshness(
                dataset=dataset,
                last_event_ts=last_event,
                last_ingested_at=last_ingested,
                now=checked_at,
                sla_minutes=slas.dataset_sla_minutes[dataset],
                source_grace_minutes=slas.source_grace_minutes,
            )
        except Exception as exc:  # noqa: BLE001 - record ERROR, continue
            error = str(exc)
            row = {
                "check_id": (
                    f"freshness:{dataset}:"
                    f"{checked_at.astimezone(UTC).strftime('%Y%m%dT%H%M')}"
                ),
                "dataset": dataset,
                "checked_at": checked_at,
                "last_event_ts": None,
                "last_ingested_at": None,
                "lag_minutes": None,
                "sla_minutes": slas.dataset_sla_minutes[dataset],
                "status": "ERROR",
            }
            ensure_monitoring_tables(spark, catalog)
            write_freshness_result(spark, catalog, row)
            results.append({**row, "error": error})
            safe_log_run(
                spark,
                catalog,
                "asx_index",
                "freshness_checks",
                "FAILED",
                started,
                error=error,
                details=f"dataset={dataset}",
                run_id=run_id,
                ended_at=datetime.now(UTC),
            )
            continue
        row = {
            "check_id": (
                f"freshness:{dataset}:"
                f"{checked_at.astimezone(UTC).strftime('%Y%m%dT%H%M')}"
            ),
            "dataset": dataset,
            "checked_at": checked_at,
            "last_event_ts": outcome.last_event_ts,
            "last_ingested_at": outcome.last_ingested_at,
            "lag_minutes": outcome.lag_minutes,
            "sla_minutes": outcome.sla_minutes,
            "status": outcome.status,
        }
        ensure_monitoring_tables(spark, catalog)
        write_freshness_result(spark, catalog, row)
        results.append({**row, "outcome": outcome})
        duration = run_duration_ms(started, datetime.now(UTC))
        safe_log_run(
            spark,
            catalog,
            "asx_index",
            "freshness_checks",
            "SUCCEEDED",
            started,
            details=(
                f"dataset={dataset} status={outcome.status} "
                f"lag_minutes={outcome.lag_minutes} "
                f"duration_ms={duration}"
            ),
            run_id=run_id,
            ended_at=datetime.now(UTC),
        )
        # Alerts: STALE always; NO_DATA only once a bar is due.
        for event in evaluate_alerts(freshness=[outcome]):
            if outcome.status == NO_DATA and not outcome.bar_due:
                continue
            raise_alert(
                spark,
                catalog,
                event.alert_type,
                event.message,
                dataset=dataset,
                entity=dataset,
                run_id=run_id,
                source_check_id=row["check_id"],
            )
    return results


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns 0 normally, 1 on STALE/ERROR, 2 on bad args."""
    parser = argparse.ArgumentParser(
        description="Session-aware freshness checks for Silver/Gold."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument(
        "--dataset",
        default="all",
        choices=("all", "silver", "gold"),
        help="Which dataset to check (default: all).",
    )
    parser.add_argument(
        "--sla-file",
        default=None,
        help="Path to data_slas.json (default: config/data_slas.json).",
    )
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)
    sla_path = args.sla_file or str(_repo_root() / "config" / "data_slas.json")
    try:
        slas = load_slas(sla_path)
    except (OSError, ValueError) as exc:
        print(f"freshness_checks: cannot load SLAs: {exc}", file=sys.stderr)
        return 2
    datasets = (
        [SILVER_DATASET, GOLD_DATASET]
        if args.dataset == "all"
        else [SILVER_DATASET if args.dataset == "silver" else GOLD_DATASET]
    )
    spark = _get_spark()
    started = datetime.now(UTC)
    log_run(
        spark,
        args.catalog,
        "asx_index",
        "freshness_checks",
        "STARTED",
        started,
        run_id=args.run_id,
    )
    results = run_freshness_checks(
        spark, args.catalog, slas, datasets, run_id=args.run_id
    )
    failed = [
        r
        for r in results
        if r["status"] == "ERROR"
        or r["status"] == STALE
        or (
            r["status"] == NO_DATA
            and r.get("outcome") is not None
            and r["outcome"].bar_due
        )
    ]
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
