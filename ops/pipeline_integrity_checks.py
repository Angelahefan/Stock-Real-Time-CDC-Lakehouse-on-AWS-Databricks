"""Phase 6: Kafka / Silver / CDF integrity checks (M4).

Checks, all persisted to ``ops.integrity_results`` (passing as well
as failing):
- Kafka offset continuity per (topic, partition) from Bronze, with
  retention ambiguity qualified explicitly (offsets below the
  observed floor are not certain loss).
- Silver/Gold business-key uniqueness (fact/MA per (symbol, bar_ts),
  daily per (symbol, trading_date)).
- Per-consumer CDF cursor progress and stall detection — no false
  alarms during normal no-input periods (a caught-up cursor is PASS).
- Gold correction completeness for recently COMPLETED historical
  work items: fact update, affected Sydney-day aggregate and the
  corrected bar plus up to 19 following MA20 rows, recomputed with
  the shared Phase 3 functions (no second transformation path).

Exit code 0 normally, 1 when any check FAILs or ERRORs, 2 on bad args.

Usage (Databricks job / spark-submit):
    python -m ops.pipeline_integrity_checks --catalog asx_dev
    python -m ops.pipeline_integrity_checks --catalog asx_dev --stall-minutes 120
"""

import argparse
import sys
from datetime import UTC, datetime, timedelta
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
    SYDNEY_TZ,
    check_gold_correction_complete,
    check_offsets,
    detect_cdf_stall,
)
from asx_index.ops import (
    ensure_monitoring_tables,
    log_run,
    raise_alert,
    run_duration_ms,
    safe_log_run,
    write_integrity_result,
)
from asx_index.parse import BarRecord
from asx_index.tables import (
    GOLD_CONSUMERS,
    compute_daily_aggregate,
    compute_moving_averages,
    get_cdf_cursor,
    silver_current_version,
)


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-integrity-checks").getOrCreate()


# ---------------------------------------------------------------------------
# Readers (small and patchable for unit tests)
# ---------------------------------------------------------------------------


def _read_bronze_offsets(
    spark: Any, catalog: str, topic: str
) -> dict[int, list[int]]:
    """Bronze offsets per partition for one topic."""
    rows = spark.sql(
        f"""SELECT partition, offset FROM {catalog}.bronze.kafka_asx_index
            WHERE topic = '{topic}'"""
    ).collect()
    per_partition: dict[int, list[int]] = {}
    for row in rows:
        per_partition.setdefault(int(row["partition"]), []).append(
            int(row["offset"])
        )
    return per_partition


def _read_duplicate_keys(
    spark: Any, catalog: str, table: str, key_sql: str
) -> list[tuple]:
    """Business keys occurring more than once in a table."""
    rows = spark.sql(
        f"""SELECT {key_sql}, COUNT(*) AS c FROM {catalog}.{table}
            GROUP BY {key_sql} HAVING COUNT(*) > 1"""
    ).collect()
    keys: list[tuple] = []
    for row in rows:
        values = tuple(row[k] for k in key_sql.split(", "))
        keys.append(values)
    return keys


def _read_cdf_state(
    spark: Any, catalog: str
) -> tuple[dict[str, int | None], dict[str, Any], int]:
    """Per-consumer cursors, last-progress times and Silver version."""
    cursors: dict[str, int | None] = {}
    progress: dict[str, Any] = {}
    for consumer in GOLD_CONSUMERS:
        cursors[consumer] = get_cdf_cursor(spark, consumer, catalog)
        rows = spark.sql(
            f"""SELECT MAX(updated_at) AS last_progress
                FROM {catalog}.ops.watermarks
                WHERE consumer_name = '{consumer}'"""
        ).collect()
        progress[consumer] = rows[0]["last_progress"] if rows else None
    return cursors, progress, silver_current_version(spark, catalog)


def _read_completed_work_items(
    spark: Any, catalog: str, limit: int
) -> list[dict[str, Any]]:
    """Most recently COMPLETED historical work items."""
    rows = spark.sql(
        f"""SELECT work_item_id, bar_ts, replay_run_id
            FROM {catalog}.ops.historical_work_items
            WHERE status = 'COMPLETED'
            ORDER BY completed_at DESC LIMIT {limit}"""
    ).collect()
    return [dict(row) for row in rows]


def _read_correction_evidence(
    spark: Any, catalog: str, bar_ts: datetime
) -> dict[str, Any]:
    """Silver/Gold rows needed to verify one corrected bar.

    Reads the Silver bars for the affected Sydney date plus the 25
    preceding bars (MA20 history), the Gold fact/daily rows and the
    MA rows from the corrected bar onwards.
    """
    day = bar_ts.astimezone(SYDNEY_TZ).date()
    day_start = datetime.combine(day, datetime.min.time(), tzinfo=SYDNEY_TZ)
    day_end = day_start + timedelta(days=1)
    start_s = day_start.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    end_s = day_end.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    bar_s = bar_ts.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    silver_rows = spark.sql(
        f"""SELECT symbol, bar_ts, open, high, low, close, volume
            FROM {catalog}.silver.asx_index_5m
            WHERE bar_ts >= TIMESTAMP '{start_s}'
              AND bar_ts < TIMESTAMP '{end_s}'
            ORDER BY bar_ts"""
    ).collect()
    history_rows = spark.sql(
        f"""SELECT symbol, bar_ts, open, high, low, close, volume
            FROM {catalog}.silver.asx_index_5m
            WHERE bar_ts < TIMESTAMP '{bar_s}'
            ORDER BY bar_ts DESC LIMIT 25"""
    ).collect()
    fact_rows = spark.sql(
        f"""SELECT bar_ts, close FROM {catalog}.gold.fact_asx_index_5m
            WHERE bar_ts = TIMESTAMP '{bar_s}'"""
    ).collect()
    daily_rows = spark.sql(
        f"""SELECT trading_date, open, high, low, close, volume,
                   volume_data_complete
            FROM {catalog}.gold.agg_daily_asx_index
            WHERE trading_date = DATE '{day.isoformat()}'"""
    ).collect()
    ma_rows = spark.sql(
        f"""SELECT bar_ts, ma5, ma20
            FROM {catalog}.gold.agg_asx_index_5m_ma
            WHERE bar_ts >= TIMESTAMP '{bar_s}'
            ORDER BY bar_ts LIMIT 20"""
    ).collect()
    return {
        "trading_date": day,
        "silver_bars": [dict(r) for r in silver_rows],
        "history_bars": [dict(r) for r in history_rows],
        "fact_row": dict(fact_rows[0]) if fact_rows else None,
        "daily_row": dict(daily_rows[0]) if daily_rows else None,
        "ma_rows": [dict(r) for r in ma_rows],
    }


def _bars_to_records(rows: list[dict[str, Any]]) -> list[BarRecord]:
    """Build BarRecords from Silver row dicts (for shared recompute)."""
    records: list[BarRecord] = []
    for row in rows:
        bar_ts = row["bar_ts"]
        records.append(
            BarRecord(
                symbol=row["symbol"],
                bar_ts=bar_ts,
                open=float(row["open"]),
                high=float(row["high"]),
                low=float(row["low"]),
                close=float(row["close"]),
                volume=(
                    None if row["volume"] is None else int(row["volume"])
                ),
                trading_date=bar_ts.astimezone(SYDNEY_TZ).date(),
            )
        )
    return records


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def _write_result(
    spark: Any,
    catalog: str,
    check: str,
    dataset: str,
    status: str,
    checked_at: datetime,
    *,
    topic: str | None = None,
    partition: int | None = None,
    expected: int | None = None,
    observed: int | None = None,
    missing: int | None = None,
    duplicates: int | None = None,
    details: str | None = None,
) -> dict[str, Any]:
    row = {
        "check_id": (
            f"integrity:{check}:"
            f"{checked_at.astimezone(UTC).strftime('%Y%m%dT%H%M')}"
        ),
        "dataset": dataset,
        "topic": topic,
        "partition": partition,
        "expected_offsets": expected,
        "observed_offsets": observed,
        "missing_offsets": missing,
        "duplicate_business_keys": duplicates,
        "checked_at": checked_at,
        "status": status,
        "details": details,
    }
    ensure_monitoring_tables(spark, catalog)
    write_integrity_result(spark, catalog, row)
    return row


def run_integrity_checks(
    spark: Any,
    catalog: str,
    *,
    topic: str = "asx_index_5m",
    partitions: list[int] | None = None,
    stall_minutes: int = 60,
    correction_limit: int = 5,
    now: datetime | None = None,
    run_id: str | None = None,
) -> list[dict[str, Any]]:
    """Run all integrity checks and persist the results.

    Returns one result dict per check. A failure in one check is
    recorded and the run continues with the others.
    """
    checked_at = now or datetime.now(UTC)
    results: list[dict[str, Any]] = []
    started = datetime.now(UTC)

    def _record(row: dict[str, Any], kind: str, entity: str) -> None:
        results.append(row)
        if row["status"] in ("FAIL", "ERROR"):
            raise_alert(
                spark,
                catalog,
                kind,
                row.get("details") or f"integrity check failed: {entity}",
                dataset=row["dataset"],
                entity=entity,
                run_id=run_id,
                source_check_id=row["check_id"],
            )

    # --- Kafka offsets per partition ------------------------------------
    try:
        per_partition = _read_bronze_offsets(spark, catalog, topic)
        wanted = partitions if partitions is not None else sorted(per_partition)
        for partition in wanted:
            observed = per_partition.get(partition, [])
            check = check_offsets(
                topic=topic, partition=partition, observed_offsets=observed
            )
            row = _write_result(
                spark,
                catalog,
                f"kafka-offsets-{partition}",
                "bronze.kafka_asx_index",
                check.status,
                checked_at,
                topic=topic,
                partition=partition,
                expected=(
                    check.expected_max - check.expected_min + 1
                    if check.expected_max >= check.expected_min
                    else 0
                ),
                observed=check.observed_count,
                missing=len(check.missing_offsets),
                details=check.details,
            )
            _record(
                row,
                "KAFKA_OFFSET_GAP",
                f"{topic}:{partition}",
            )
    except Exception as exc:  # noqa: BLE001 - record ERROR, continue
        row = _write_result(
            spark,
            catalog,
            "kafka-offsets",
            "bronze.kafka_asx_index",
            "ERROR",
            checked_at,
            topic=topic,
            details=f"offset check failed: {exc}",
        )
        results.append(row)

    # --- Business-key uniqueness ----------------------------------------
    for table, key_sql, label in (
        ("silver.asx_index_5m", "symbol, bar_ts", "silver-unique"),
        ("gold.fact_asx_index_5m", "symbol, bar_ts", "gold-fact-unique"),
        (
            "gold.agg_daily_asx_index",
            "symbol, trading_date",
            "gold-daily-unique",
        ),
    ):
        try:
            keys = _read_duplicate_keys(spark, catalog, table, key_sql)
            # One row per distinct duplicated key (GROUP BY ... HAVING
            # COUNT(*) > 1), so the count is the number of rows, not
            # the number of repeats within that list — applying
            # check_unique_keys here would always return 0.
            count = len(keys)
            status = "FAIL" if count else "PASS"
            row = _write_result(
                spark,
                catalog,
                label,
                table,
                status,
                checked_at,
                duplicates=count,
                details=(
                    f"{count} duplicate business key(s)"
                    if count
                    else "business keys unique"
                ),
            )
            _record(row, "DUPLICATE_BUSINESS_KEY", table)
        except Exception as exc:  # noqa: BLE001 - record ERROR, continue
            row = _write_result(
                spark,
                catalog,
                label,
                table,
                "ERROR",
                checked_at,
                details=f"uniqueness check failed: {exc}",
            )
            results.append(row)

    # --- CDF consumer progress ------------------------------------------
    try:
        cursors, progress, current = _read_cdf_state(spark, catalog)
        for consumer in GOLD_CONSUMERS:
            stall = detect_cdf_stall(
                consumer=consumer,
                cursor=cursors.get(consumer),
                current_version=current,
                last_progress_at=progress.get(consumer),
                now=checked_at,
                stall_minutes=stall_minutes,
            )
            row = _write_result(
                spark,
                catalog,
                f"cdf-{consumer}",
                "ops.watermarks",
                stall.status,
                checked_at,
                details=stall.details,
            )
            _record(row, "CDF_PROGRESS_STALLED", consumer)
    except Exception as exc:  # noqa: BLE001 - record ERROR, continue
        row = _write_result(
            spark,
            catalog,
            "cdf-progress",
            "ops.watermarks",
            "ERROR",
            checked_at,
            details=f"CDF progress check failed: {exc}",
        )
        results.append(row)

    # --- Gold correction completeness -----------------------------------
    try:
        items = _read_completed_work_items(spark, catalog, correction_limit)
        for item in items:
            bar_ts = item["bar_ts"]
            evidence = _read_correction_evidence(spark, catalog, bar_ts)
            day_bars = _bars_to_records(evidence["silver_bars"])
            history = _bars_to_records(evidence["history_bars"])
            expected_daily = compute_daily_aggregate(
                "^AXJO", evidence["trading_date"], day_bars
            )
            expected_daily_dict = (
                None
                if expected_daily is None
                else {
                    "open": expected_daily.open,
                    "high": expected_daily.high,
                    "low": expected_daily.low,
                    "close": expected_daily.close,
                    "volume": expected_daily.volume,
                    "volume_data_complete": (
                        expected_daily.volume_data_complete
                    ),
                }
            )
            ordered_history = sorted(
                history + day_bars, key=lambda b: b.bar_ts
            )
            ma_rows = compute_moving_averages(ordered_history)
            wanted = [
                (r.bar_ts, r.ma5, r.ma20)
                for r in ma_rows
                if r.bar_ts >= bar_ts
            ][:20]
            silver_row = next(
                (b for b in day_bars if b.bar_ts == bar_ts), None
            )
            expected_close = silver_row.close if silver_row else None
            check = check_gold_correction_complete(
                bar_ts=bar_ts,
                expected_close=(
                    expected_close if expected_close is not None else 0.0
                ),
                fact_row=evidence["fact_row"],
                expected_daily=expected_daily_dict,
                daily_row=evidence["daily_row"],
                expected_ma=wanted,
                ma_rows=evidence["ma_rows"],
            )
            status = "PASS" if check.complete else "FAIL"
            row = _write_result(
                spark,
                catalog,
                f"correction-{item['work_item_id']}",
                "gold",
                status,
                checked_at,
                details=(
                    "correction complete"
                    if check.complete
                    else f"incomplete: {', '.join(check.mismatched)}"
                    + (
                        f"; missing MA rows: {len(check.missing_ma)}"
                        if check.missing_ma
                        else ""
                    )
                ),
            )
            _record(
                row,
                "GOLD_CORRECTION_INCOMPLETE",
                bar_ts.isoformat(),
            )
    except Exception as exc:  # noqa: BLE001 - record ERROR, continue
        row = _write_result(
            spark,
            catalog,
            "correction-completeness",
            "gold",
            "ERROR",
            checked_at,
            details=f"correction check failed: {exc}",
        )
        results.append(row)

    duration = run_duration_ms(started, datetime.now(UTC))
    failed = [r for r in results if r["status"] in ("FAIL", "ERROR")]
    safe_log_run(
        spark,
        catalog,
        "asx_index",
        "pipeline_integrity_checks",
        "FAILED" if failed else "SUCCEEDED",
        started,
        details=(
            f"checks={len(results)} failed={len(failed)} "
            f"duration_ms={duration}"
        ),
        run_id=run_id,
        ended_at=datetime.now(UTC),
    )
    return results


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns 0 normally, 1 on FAIL/ERROR, 2 on bad args."""
    parser = argparse.ArgumentParser(
        description="Kafka/Silver/CDF integrity checks."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument("--topic", default="asx_index_5m")
    parser.add_argument(
        "--partitions",
        default=None,
        help="Comma-separated partitions to check (default: all found).",
    )
    parser.add_argument("--stall-minutes", type=int, default=60)
    parser.add_argument("--correction-limit", type=int, default=5)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)
    if args.stall_minutes <= 0 or args.correction_limit < 0:
        print("stall-minutes must be positive; correction-limit >= 0",
              file=sys.stderr)
        return 2
    partitions = (
        [int(p) for p in args.partitions.split(",")] if args.partitions else None
    )
    spark = _get_spark()
    started = datetime.now(UTC)
    log_run(
        spark,
        args.catalog,
        "asx_index",
        "pipeline_integrity_checks",
        "STARTED",
        started,
        run_id=args.run_id,
    )
    results = run_integrity_checks(
        spark,
        args.catalog,
        topic=args.topic,
        partitions=partitions,
        stall_minutes=args.stall_minutes,
        correction_limit=args.correction_limit,
        run_id=args.run_id,
    )
    failed = [r for r in results if r["status"] in ("FAIL", "ERROR")]
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
