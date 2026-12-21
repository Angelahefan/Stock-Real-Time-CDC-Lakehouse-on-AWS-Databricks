"""Phase 6: end-of-day reconciliation and controlled replay (M5).

Compares the distinct valid Silver bars for one Sydney trading
session against the expected slots from the verified ASX calendar
(72 on a normal full day, 50 on an early-close day), writes the
outcome to ``ops.reconciliation_results`` and, when bars are missing,
requests a replay through the Phase 5 bounded backfill interface —
dry-run first, execution only under its approval policy
(--execute + --incident-id). ``BACKFILLED`` is recorded only after a
verified post-replay recheck of Silver *and* the required Gold
outputs; otherwise the status stays GAP (or ERROR on failure).

Rules (plan §8, ADR-005 §6.11):
- Holidays/weekends are NOT_APPLICABLE, not gaps. Dates beyond the
  verified calendar are NOT_APPLICABLE too (never a false GAP).
- A missing bar already covered by a PENDING/APPROVED/RUNNING
  historical work item is not re-requested.
- Maximum lookback is 5 days (an operational search bound, not the
  24-hour automatic processing cutoff).
- Nothing is fabricated: a slot with no recoverable source history
  stays a GAP with the reason recorded.
- This tool never executes a backfill on its own: execution goes
  through ``recovery.execute_backfill`` with its lock, coverage and
  approval checks.

Usage (Databricks job / spark-submit):
    python -m ops.recon_eod --catalog asx_dev
    python -m ops.recon_eod --catalog asx_dev --date 2026-12-09
    python -m ops.recon_eod --catalog asx_dev --date 2026-12-09 \\
        --execute --incident-id INC-123 --operator angela
"""

import argparse
import sys
from datetime import UTC, date, datetime, time, timedelta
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

from asx_index.errors import PipelineError, sanitize_message
from asx_index.monitoring import (
    SYDNEY_TZ,
    as_utc_aware,
    evaluate_alerts,
    expected_session_slots,
    most_recent_completed_session,
    optional_closing_slots,
    reconcile_session,
    session_kind,
)
from asx_index.ops import (
    ensure_monitoring_tables,
    exit_with_code,
    log_run,
    raise_alert,
    run_duration_ms,
    safe_log_run,
    write_recon_result,
)
from asx_index.recovery import (
    build_backfill_plan,
    execute_backfill,
    read_bronze_source,
    recover_gold_consumer,
)
from asx_index.tables import merge_silver

SYMBOL = "^AXJO"
MAX_LOOKBACK_DAYS = 5


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-eod-reconciliation").getOrCreate()


def _session_bounds(day: date) -> tuple[datetime, datetime]:
    """UTC [start, end) bounds for one Sydney trading date."""
    start = datetime.combine(day, time(10, 0), tzinfo=SYDNEY_TZ)
    end = datetime.combine(day + timedelta(days=1), time(10, 0), tzinfo=SYDNEY_TZ)
    return start.astimezone(UTC), end.astimezone(UTC)


def _read_silver_bars(spark: Any, catalog: str, day: date) -> list[datetime]:
    """Distinct Silver bar starts for one Sydney trading date."""
    start, end = _session_bounds(day)
    start_s = start.strftime("%Y-%m-%d %H:%M:%S")
    end_s = end.strftime("%Y-%m-%d %H:%M:%S")
    rows = spark.sql(
        f"""SELECT DISTINCT bar_ts FROM {catalog}.silver.asx_index_5m
            WHERE bar_ts >= TIMESTAMP '{start_s}'
              AND bar_ts < TIMESTAMP '{end_s}'"""
    ).collect()
    # Spark collect() returns naive datetimes; normalize to aware
    # UTC at the read boundary (Phase 6 audit H1) — otherwise the
    # comparison against the aware expected slots never matches and
    # every session reports GAP with all 72 slots missing.
    return [
        as_utc_aware(r["bar_ts"])
        for r in rows
        if r["bar_ts"] is not None
    ]


def _read_work_items_for(
    spark: Any, catalog: str, bar_ts: list[datetime]
) -> list[dict[str, Any]]:
    """Open historical work items covering the given bar starts."""
    if not bar_ts:
        return []
    stamps = ", ".join(
        f"TIMESTAMP '{ts.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')}'"
        for ts in sorted(
            as_utc_aware(ts) for ts in bar_ts if as_utc_aware(ts) is not None
        )
    )
    rows = spark.sql(
        f"""SELECT work_item_id, bar_ts, status
            FROM {catalog}.ops.historical_work_items
            WHERE bar_ts IN ({stamps})
              AND status IN ('PENDING', 'APPROVED', 'RUNNING')"""
    ).collect()
    # Spark collect() returns naive datetimes (Phase 6 audit H1):
    # normalize so the coverage comparison against the aware missing
    # slots recognises covered bars instead of re-requesting them.
    items = []
    for row in rows:
        item = dict(row)
        item["bar_ts"] = as_utc_aware(item.get("bar_ts"))
        items.append(item)
    return items


def _read_gold_coverage(
    spark: Any, catalog: str, day: date, bar_ts: list[datetime]
) -> dict[str, Any]:
    """Which of the given bars are present in fact/daily/MA Gold."""
    stamps = ", ".join(
        f"TIMESTAMP '{ts.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')}'"
        for ts in sorted(
            as_utc_aware(ts) for ts in bar_ts if as_utc_aware(ts) is not None
        )
    )
    fact_rows = spark.sql(
        f"""SELECT bar_ts FROM {catalog}.gold.fact_asx_index_5m
            WHERE bar_ts IN ({stamps})"""
    ).collect() if bar_ts else []
    ma_rows = spark.sql(
        f"""SELECT bar_ts FROM {catalog}.gold.agg_asx_index_5m_ma
            WHERE bar_ts IN ({stamps})"""
    ).collect() if bar_ts else []
    daily_rows = spark.sql(
        f"""SELECT trading_date FROM {catalog}.gold.agg_daily_asx_index
            WHERE trading_date = DATE '{day.isoformat()}'"""
    ).collect()
    # Spark collect() returns naive datetimes (Phase 6 audit H1):
    # normalize so the post-replay recheck recognises Gold coverage
    # instead of concluding BACKFILLED is unreachable.
    return {
        "fact": {
            as_utc_aware(r["bar_ts"])
            for r in fact_rows
            if r["bar_ts"] is not None
        },
        "ma": {
            as_utc_aware(r["bar_ts"])
            for r in ma_rows
            if r["bar_ts"] is not None
        },
        "daily_present": len(daily_rows) > 0,
    }


def _read_existing_runs(spark: Any, catalog: str, run_id: str) -> list[dict]:
    """Current pipeline_runs rows for one run id (lock check input)."""
    rows = spark.sql(
        f"""SELECT run_id, status FROM {catalog}.ops.pipeline_runs
            WHERE run_id = '{run_id}'"""
    ).collect()
    return [dict(r) for r in rows]


def _write_run_fn(spark: Any, catalog: str):
    def _write(row: dict[str, Any]) -> None:
        from asx_index.ops import write_pipeline_run

        write_pipeline_run(spark, catalog, row)

    return _write


def _apply_gold_fn(spark: Any, catalog: str):
    def _apply(consumer: str) -> dict[str, Any]:
        return recover_gold_consumer(spark, catalog, consumer)

    return _apply


def _raise_alert_events(
    spark: Any,
    catalog: str,
    events: list[Any],
    *,
    dataset: str | None = None,
    run_id: str | None = None,
    source_check_id: str | None = None,
) -> None:
    """Persist alert events produced by ``evaluate_alerts``.

    Alerts only ever write an ``ops.alerts`` row; they never execute
    a backfill or bypass operator approval.
    """
    for event in events:
        raise_alert(
            spark,
            catalog,
            event.alert_type,
            event.message,
            dataset=dataset,
            entity=event.entity,
            run_id=run_id,
            source_check_id=source_check_id,
        )


def run_reconciliation(
    spark: Any,
    catalog: str,
    trading_date: date,
    *,
    read_silver_fn: Any | None = None,
    read_work_items_fn: Any | None = None,
    read_gold_fn: Any | None = None,
    backfill_fn: Any | None = None,
    now: datetime | None = None,
    execute: bool = False,
    incident_id: str | None = None,
    operator: str | None = None,
    max_lookback_days: int = MAX_LOOKBACK_DAYS,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Reconcile one Sydney trading session; return the result row.

    ``read_silver_fn(spark, catalog, day)`` returns distinct Silver
    bar starts; ``read_work_items_fn(spark, catalog, bar_ts)`` returns
    open work items for those bars; ``read_gold_fn(spark, catalog,
    day, bar_ts)`` returns fact/MA coverage; ``backfill_fn(plan)``
    runs the Phase 5 backfill (dry-run or execute) and returns its
    result dict. All default to the live Spark adapters when None.
    """
    checked_at = now or datetime.now(UTC)
    started = datetime.now(UTC)
    kind = session_kind(trading_date)
    if (
        kind in ("full", "early_close")
        and trading_date > checked_at.astimezone(SYDNEY_TZ).date()
    ):
        # A future trading session has no bars yet: requesting a
        # backfill for it would chase bars that have not happened
        # (L8). A future holiday/unverified date is NOT_APPLICABLE
        # instead (handled below) — never a backfill request.
        raise ValueError(
            f"trading date {trading_date.isoformat()} is in the future"
        )
    recon_id = (
        f"recon:{SYMBOL}:{trading_date.isoformat()}:"
        f"{checked_at.astimezone(UTC).strftime('%Y%m%dT%H%M')}"
    )

    def _write(status: str, **extra: Any) -> dict[str, Any]:
        row = {
            "recon_id": recon_id,
            "symbol": SYMBOL,
            "trading_date_sydney": trading_date,
            "session_type": kind if kind in ("full", "early_close") else None,
            "expected_count": extra.pop("expected_count", 0),
            "actual_distinct_count": extra.pop("actual_distinct_count", 0),
            "missing_bar_ts": extra.pop("missing_bar_ts", []),
            "unexpected_bar_ts": extra.pop("unexpected_bar_ts", []),
            "replay_run_id": extra.pop("replay_run_id", None),
            "checked_at": checked_at,
            "status": status,
            **extra,
        }
        ensure_monitoring_tables(spark, catalog)
        write_recon_result(spark, catalog, row)
        return row

    def _log(status: str, details: str) -> None:
        duration = run_duration_ms(started, datetime.now(UTC))
        safe_log_run(
            spark,
            catalog,
            "asx_index",
            "recon_eod",
            status,
            started,
            details=f"{details} duration_ms={duration}",
            run_id=run_id,
            ended_at=datetime.now(UTC),
        )

    if kind in ("closed", "unverified"):
        row = _write(
            "NOT_APPLICABLE",
            expected_count=0,
            actual_distinct_count=0,
        )
        _log(
            "SUCCEEDED",
            f"date={trading_date.isoformat()} session={kind} "
            f"(no trading session; calendar unverified)"
            if kind == "unverified"
            else f"date={trading_date.isoformat()} session={kind}",
        )
        return row

    expected = expected_session_slots(trading_date)
    read_silver = read_silver_fn or _read_silver_bars
    actual = [
        as_utc_aware(ts)
        for ts in read_silver(spark, catalog, trading_date)
        if as_utc_aware(ts) is not None
    ]
    comparison = reconcile_session(
        expected, actual, optional_closing_slots(trading_date)
    )
    if comparison.status == "OK":
        row = _write(
            "OK",
            expected_count=comparison.expected_count,
            actual_distinct_count=comparison.actual_distinct_count,
        )
        _log(
            "SUCCEEDED",
            f"date={trading_date.isoformat()} slots complete "
            f"({comparison.actual_distinct_count}/{comparison.expected_count})",
        )
        return row

    # --- GAP: inspect work items, lookback, then replay ---------------
    today_sydney = checked_at.astimezone(SYDNEY_TZ).date()
    age_days = (today_sydney - trading_date).days
    if age_days > max_lookback_days:
        row = _write(
            "GAP",
            expected_count=comparison.expected_count,
            actual_distinct_count=comparison.actual_distinct_count,
            missing_bar_ts=list(comparison.missing),
            unexpected_bar_ts=list(comparison.unexpected),
        )
        _log(
            "FAILED",
            f"date={trading_date.isoformat()} GAP: {len(comparison.missing)} "
            f"missing slot(s), beyond {max_lookback_days}-day lookback "
            f"({age_days}d); no replay requested",
        )
        _raise_alert_events(
            spark,
            catalog,
            evaluate_alerts(
                eod_status="GAP",
                eod_trading_date=trading_date.isoformat(),
            ),
            dataset="silver.asx_index_5m",
            run_id=run_id,
            source_check_id=recon_id,
        )
        return row

    read_items = read_work_items_fn or _read_work_items_for
    open_items = read_items(spark, catalog, list(comparison.missing))
    covered = {item["bar_ts"] for item in open_items}
    uncovered = [ts for ts in comparison.missing if ts not in covered]
    if not uncovered:
        row = _write(
            "GAP",
            expected_count=comparison.expected_count,
            actual_distinct_count=comparison.actual_distinct_count,
            missing_bar_ts=list(comparison.missing),
            unexpected_bar_ts=list(comparison.unexpected),
        )
        _log(
            "SUCCEEDED",
            f"date={trading_date.isoformat()} GAP: "
            f"{len(comparison.missing)} missing slot(s), all already "
            f"covered by open historical work items; no new replay",
        )
        return row

    # Replay the uncovered interval through the Phase 5 interface.
    start = min(uncovered)
    end = max(uncovered) + timedelta(minutes=5)
    backfill = backfill_fn or _default_backfill_fn(spark, catalog)
    try:
        plan = build_backfill_plan(
            source="bronze",
            symbol=SYMBOL,
            start=start,
            end=end,
            incident_id=incident_id,
            operator=operator,
            execute=execute,
        )
    except ValueError as exc:
        row = _write(
            "ERROR",
            expected_count=comparison.expected_count,
            actual_distinct_count=comparison.actual_distinct_count,
            missing_bar_ts=list(comparison.missing),
            unexpected_bar_ts=list(comparison.unexpected),
        )
        _log("FAILED", f"date={trading_date.isoformat()} invalid replay: {exc}")
        _raise_alert_events(
            spark,
            catalog,
            evaluate_alerts(
                pipeline_failures=[
                    {
                        "pipeline": "recon_eod",
                        "details": (
                            f"invalid replay plan for "
                            f"{trading_date.isoformat()}: {exc}"
                        ),
                    }
                ]
            ),
            dataset="recon_eod",
            run_id=run_id,
            source_check_id=recon_id,
        )
        raise
    try:
        result = backfill(plan)
    except PipelineError as exc:
        row = _write(
            "GAP",
            expected_count=comparison.expected_count,
            actual_distinct_count=comparison.actual_distinct_count,
            missing_bar_ts=list(comparison.missing),
            unexpected_bar_ts=list(comparison.unexpected),
        )
        _log(
            "FAILED",
            f"date={trading_date.isoformat()} replay blocked: "
            f"{sanitize_message(str(exc))}",
        )
        _raise_alert_events(
            spark,
            catalog,
            evaluate_alerts(
                source_unavailable=[
                    {
                        "entity": trading_date.isoformat(),
                        "details": (
                            f"backfill for {trading_date.isoformat()} "
                            f"blocked: {sanitize_message(str(exc))}"
                        ),
                    }
                ]
            ),
            dataset="silver.asx_index_5m",
            run_id=run_id,
            source_check_id=recon_id,
        )
        return row
    except Exception as exc:
        row = _write(
            "ERROR",
            expected_count=comparison.expected_count,
            actual_distinct_count=comparison.actual_distinct_count,
            missing_bar_ts=list(comparison.missing),
            unexpected_bar_ts=list(comparison.unexpected),
        )
        _log(
            "FAILED",
            f"date={trading_date.isoformat()} replay failed: "
            f"{sanitize_message(str(exc))}",
        )
        _raise_alert_events(
            spark,
            catalog,
            evaluate_alerts(
                backfill_failures=[
                    {
                        "replay_id": plan.replay_id,
                        "details": (
                            f"backfill for {trading_date.isoformat()} "
                            f"failed: {sanitize_message(str(exc))}"
                        ),
                    }
                ]
            ),
            dataset="silver.asx_index_5m",
            run_id=run_id,
            source_check_id=recon_id,
        )
        raise
    if plan.dry_run:
        row = _write(
            "GAP",
            expected_count=comparison.expected_count,
            actual_distinct_count=comparison.actual_distinct_count,
            missing_bar_ts=list(comparison.missing),
            unexpected_bar_ts=list(comparison.unexpected),
            replay_run_id=result.get("replay_id"),
        )
        _log(
            "SUCCEEDED",
            f"date={trading_date.isoformat()} GAP: "
            f"{len(uncovered)} uncovered missing slot(s); dry-run plan "
            f"{result.get('replay_id')} validated, execution not requested",
        )
        return row

    # --- Post-replay recheck: Silver AND Gold must verify -------------
    read_gold = read_gold_fn or _read_gold_coverage
    actual_after = [
        as_utc_aware(ts)
        for ts in read_silver(spark, catalog, trading_date)
        if as_utc_aware(ts) is not None
    ]
    comparison_after = reconcile_session(
        expected, actual_after, optional_closing_slots(trading_date)
    )
    coverage = read_gold(spark, catalog, trading_date, list(comparison.missing))
    still_missing = [
        ts for ts in comparison.missing if ts not in set(actual_after)
    ]
    gold_ok = (
        all(ts in coverage["fact"] for ts in comparison.missing)
        and all(ts in coverage["ma"] for ts in comparison.missing)
        and coverage["daily_present"]
    )
    if not still_missing and comparison_after.status == "OK" and gold_ok:
        row = _write(
            "BACKFILLED",
            expected_count=comparison_after.expected_count,
            actual_distinct_count=comparison_after.actual_distinct_count,
            replay_run_id=result.get("replay_id"),
        )
        _log(
            "SUCCEEDED",
            f"date={trading_date.isoformat()} BACKFILLED via "
            f"{result.get('replay_id')}: Silver and Gold rechecked",
        )
        return row
    row = _write(
        "GAP",
        expected_count=comparison_after.expected_count,
        actual_distinct_count=comparison_after.actual_distinct_count,
        missing_bar_ts=list(comparison_after.missing),
        unexpected_bar_ts=list(comparison_after.unexpected),
        replay_run_id=result.get("replay_id"),
    )
    _log(
        "FAILED",
        f"date={trading_date.isoformat()} GAP after replay "
        f"{result.get('replay_id')}: {len(still_missing)} slot(s) still "
        f"missing, Gold verified={gold_ok}",
    )
    _raise_alert_events(
        spark,
        catalog,
        evaluate_alerts(
            eod_status="GAP",
            eod_trading_date=trading_date.isoformat(),
        ),
        dataset="silver.asx_index_5m",
        run_id=run_id,
        source_check_id=recon_id,
    )
    return row


def _default_backfill_fn(spark: Any, catalog: str):
    """Live adapter: run a backfill plan through Phase 5."""

    def _run(plan: Any) -> dict[str, Any]:
        return execute_backfill(
            plan,
            catalog=catalog,
            read_source=lambda p: read_bronze_source(
                spark, catalog, p.start, p.end
            ),
            merge_silver_fn=lambda batch, catalog_, run_id, approved_override: (
                merge_silver(
                    batch,
                    catalog_,
                    run_id=run_id,
                    approved_override=approved_override,
                    spark=spark,
                )
            ),
            apply_gold_fn=_apply_gold_fn(spark, catalog),
            write_run_fn=_write_run_fn(spark, catalog),
            existing_runs=_read_existing_runs(
                spark, catalog, plan.replay_id
            ),
        )

    return _run


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns 0 on OK/NOT_APPLICABLE, 1 on GAP/ERROR,
    2 on bad arguments."""
    parser = argparse.ArgumentParser(
        description="End-of-day reconciliation for one Sydney session."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument(
        "--date",
        default=None,
        help="Sydney trading date YYYY-MM-DD (default: most recent "
        "completed session).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate the replay plan; perform no writes (default).",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute the replay under the Phase 5 approval policy. "
        "Requires --incident-id.",
    )
    parser.add_argument("--incident-id", default=None)
    parser.add_argument("--operator", default=None)
    parser.add_argument(
        "--max-lookback-days", type=int, default=MAX_LOOKBACK_DAYS
    )
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)
    if args.dry_run and args.execute:
        parser.error("choose one of --dry-run and --execute")
    if args.execute and not args.incident_id:
        parser.error("--execute requires --incident-id")
    if args.max_lookback_days < 0:
        parser.error("--max-lookback-days must be >= 0")
    now = datetime.now(UTC)
    if args.date:
        try:
            trading_date = date.fromisoformat(args.date)
        except ValueError:
            print(f"invalid --date: {args.date!r}", file=sys.stderr)
            return 2
        if trading_date > now.astimezone(SYDNEY_TZ).date():
            # L8: a future date has no bars yet — never request a
            # backfill for bars that have not happened.
            print(
                f"invalid --date: {args.date!r} is in the future",
                file=sys.stderr,
            )
            return 2
    else:
        trading_date = most_recent_completed_session(now)
    spark = _get_spark()
    started = datetime.now(UTC)
    log_run(
        spark,
        args.catalog,
        "asx_index",
        "recon_eod",
        "STARTED",
        started,
        run_id=args.run_id,
    )
    try:
        result = run_reconciliation(
            spark,
            args.catalog,
            trading_date,
            now=now,
            execute=args.execute,
            incident_id=args.incident_id,
            operator=args.operator,
            max_lookback_days=args.max_lookback_days,
            run_id=args.run_id,
        )
    except Exception as exc:  # noqa: BLE001 - fail loudly, keep the row
        print(
            f"recon_eod failed: {sanitize_message(str(exc))}",
            file=sys.stderr,
        )
        return 1
    return 0 if result["status"] in ("OK", "NOT_APPLICABLE", "BACKFILLED") else 1


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
