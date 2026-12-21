"""Phase 4: quarantine review and reprocessing entrypoint (DQ7).

Reads ``NEW`` rows from ``ops.quarantine`` and revalidates each one
through the shared parse + DQ + Silver path (``dq`` /
``revalidate_quarantine_record`` + ``tables.merge_silver``) — never a
separate review-only rule set. Every outcome is audited by updating
the quarantine row's status; the raw payload is never overwritten.

Dispositions (from ``revalidate_quarantine_record``):
- ``reprocessable`` — reprocessed into Silver via ``merge_silver``;
  row becomes ``REPROCESSED`` with ``reprocessed_at`` set. If the
  shared Silver path still reports a conflict for the row, it is
  marked ``REVIEWED`` as a conflict instead (defensive: the
  revalidation already checked precedence against current Silver).
- ``historical_pending`` — valid but older than 24h and not approved:
  routed to a ``ops.historical_work_items`` row by ``merge_silver``
  and marked ``REVIEWED`` (it is not a DQ failure and is never
  quarantined for age alone).
- ``conflict`` — an ADR-001 correction conflict against current
  Silver: marked ``REVIEWED`` with the conflict reason; a human
  resolves it.
- ``still_invalid`` — still fails the rules: left ``NEW`` for a human
  to fix.

``--reprocess-approved`` is the explicit operator approval for this
run (Phase 5 Historical Backfill approval control): with it, valid
>24h records are reprocessed into Silver instead of being routed to
work items. Without it they go to work items. Age alone never makes
a record invalid.

``--reviewed-by`` is recorded in the job log only: the ADR-005
quarantine table has no ``reviewed_by`` column.

Usage (Databricks job / notebook %run / spark-submit):
    python -m ops.quarantine_review --catalog asx_dev --dry-run
    python -m ops.quarantine_review --catalog asx_dev --limit 50
    python -m ops.quarantine_review --catalog asx_dev \
        --reprocess-approved --replay-run-id replay-2026-12-10-01

Exit code 0 = all reviewed rows handled, 1 = one or more rows errored.
"""

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path


# Allow running from the repo root (Databricks Git folder or local
# clone) or from ops/ itself: walk up from cwd to the ancestor that
# holds src/asx_index, mirroring the notebooks' repo-root import fix.
def _repo_root() -> Path:
    for candidate in (Path.cwd(), *Path.cwd().parents):
        if (candidate / "src" / "asx_index").is_dir():
            return candidate
    return Path.cwd()


sys.path.insert(0, str(_repo_root() / "src"))

from asx_index.dq import (
    DataQualityError,
    default_rules,
    evaluate_payload,
    revalidate_quarantine_record,
)
from asx_index.ops import exit_with_code, update_quarantine_status
from asx_index.tables import SilverCandidate, merge_silver


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-quarantine-review").getOrCreate()


def _one_row_batch(spark, row) -> object:
    """Build the one-row Kafka-shaped batch ``merge_silver`` expects."""
    return spark.createDataFrame(
        [
            (
                None,  # key: not stored in ops.quarantine
                bytes(row["raw_value"]) if row["raw_value"] is not None else b"",
                row["topic"],
                int(row["partition"]),
                int(row["offset"]),
                row["detected_at"],
            )
        ],
        schema=["key", "value", "topic", "partition", "offset", "timestamp"],
    )


def _read_accepted_row(spark, catalog: str, symbol: str, bar_ts):
    """Current Silver row for a business key, as a SilverCandidate.

    Returns None when Silver has no row for the key. Used so
    revalidation can check ADR-001 correction precedence against
    current Silver state.
    """
    stamp = bar_ts.strftime("%Y-%m-%d %H:%M:%S")
    rows = spark.sql(
        f"""SELECT symbol, bar_ts, open, high, low, close, volume,
                   topic, partition, offset
            FROM {catalog}.silver.asx_index_5m
            WHERE symbol = '{symbol}'
              AND bar_ts = TIMESTAMP '{stamp}'"""
    ).collect()
    if not rows:
        return None
    r = rows[0]
    return SilverCandidate(
        symbol=r["symbol"],
        bar_ts=r["bar_ts"],
        open=r["open"],
        high=r["high"],
        low=r["low"],
        close=r["close"],
        volume=r["volume"],
        topic=r["topic"],
        partition=r["partition"],
        offset=r["offset"],
    )


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns a process exit code (0 ok, 1 errors)."""
    parser = argparse.ArgumentParser(
        description="Revalidate NEW ops.quarantine rows through the shared "
        "parse/DQ/Silver path and reprocess or route them."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print what would happen; change nothing.",
    )
    parser.add_argument(
        "--limit", type=int, default=100, help="Max NEW rows to review."
    )
    parser.add_argument(
        "--reviewed-by",
        default=None,
        help="Operator name for the job log (not stored in the table).",
    )
    parser.add_argument(
        "--reprocess-approved",
        action="store_true",
        help="Operator approval for this run: reprocess valid >24h "
        "records into Silver instead of routing them to work items.",
    )
    parser.add_argument(
        "--replay-run-id",
        default=None,
        help="Run id recorded in dq_results / work items for reprocessed rows.",
    )
    args = parser.parse_args(argv)
    if args.limit < 1:
        parser.error("--limit must be >= 1")

    spark = _get_spark()
    now = datetime.now(UTC)
    rows = spark.sql(
        f"""SELECT quarantine_id, topic, partition, offset, raw_value,
                   failed_rules, error_details, detected_at
            FROM {args.catalog}.ops.quarantine
            WHERE status = 'NEW'
            ORDER BY detected_at ASC
            LIMIT {args.limit}"""
    ).collect()
    print(f"reviewing {len(rows)} NEW quarantine row(s) in {args.catalog}")
    if args.reviewed_by:
        print(f"reviewed_by={args.reviewed_by} (job log only)")
    counts = {
        "reprocessed": 0,
        "historical_pending": 0,
        "conflict": 0,
        "still_invalid": 0,
        "errors": 0,
    }
    rules = default_rules()
    for row in rows:
        raw = bytes(row["raw_value"]) if row["raw_value"] is not None else b""
        # Parse once to obtain the business key, so the current Silver
        # row can be read for the ADR-001 precedence check; the
        # authoritative revalidation below re-runs the same shared
        # parse + DQ path (one extra small JSON parse per row).
        payload = evaluate_payload(
            raw,
            topic=row["topic"],
            partition=row["partition"],
            offset=row["offset"],
            kafka_timestamp=row["detected_at"],
            expected_symbol="^AXJO",
            rules=rules,
        )
        if payload.quarantine is not None:
            print(
                f"{row['quarantine_id']} {row['topic']}:{row['partition']}:"
                f"{row['offset']} -> still_invalid "
                f"({payload.record_evaluation.failed})"
            )
            counts["still_invalid"] += 1
            continue
        assert payload.bar is not None
        accepted = _read_accepted_row(
            spark, args.catalog, payload.bar.symbol, payload.bar.bar_ts
        )
        result = revalidate_quarantine_record(
            raw,
            topic=row["topic"],
            partition=row["partition"],
            offset=row["offset"],
            kafka_timestamp=row["detected_at"],
            expected_symbol="^AXJO",
            approved_override=args.reprocess_approved,
            replay_run_id=args.replay_run_id,
            rules=rules,
            accepted=accepted,
        )
        disposition = result.disposition
        print(
            f"{row['quarantine_id']} {row['topic']}:{row['partition']}:"
            f"{row['offset']} -> {disposition}"
            + (f" ({result.note})" if result.note else "")
        )
        if args.dry_run:
            continue
        try:
            if disposition == "reprocessable":
                summary = merge_silver(
                    _one_row_batch(spark, row),
                    args.catalog,
                    run_id=args.replay_run_id,
                    approved_override=args.reprocess_approved,
                    spark=spark,
                )
                if summary.get("conflicts"):
                    # Defensive: revalidation already checked
                    # precedence, so this means Silver moved between
                    # the check and the write — keep it for a human.
                    update_quarantine_status(
                        spark,
                        args.catalog,
                        row["quarantine_id"],
                        "REVIEWED",
                        error_details=(
                            "ADR-001 correction conflict against current "
                            "Silver at reprocess time; resolve manually"
                        ),
                    )
                    counts["conflict"] += 1
                else:
                    update_quarantine_status(
                        spark,
                        args.catalog,
                        row["quarantine_id"],
                        "REPROCESSED",
                        reprocessed_at=now,
                    )
                    counts["reprocessed"] += 1
            elif disposition == "historical_pending":
                # Shared Silver path routes it to a work item; the
                # quarantine row is then closed as reviewed.
                merge_silver(
                    _one_row_batch(spark, row),
                    args.catalog,
                    run_id=args.replay_run_id,
                    spark=spark,
                )
                update_quarantine_status(
                    spark,
                    args.catalog,
                    row["quarantine_id"],
                    "REVIEWED",
                    error_details=(
                        "valid record older than 24h; routed to "
                        "ops.historical_work_items (not a DQ failure)"
                    ),
                )
                counts["historical_pending"] += 1
            elif disposition == "conflict":
                update_quarantine_status(
                    spark,
                    args.catalog,
                    row["quarantine_id"],
                    "REVIEWED",
                    error_details=f"ADR-001 correction conflict: {result.note}",
                )
                counts["conflict"] += 1
            else:  # still_invalid: leave NEW for a human to fix.
                counts["still_invalid"] += 1
        except DataQualityError as exc:
            counts["errors"] += 1
            print(
                f"ERROR reprocessing {row['quarantine_id']}: {exc} "
                "(row left NEW)"
            )
    print(f"done: {counts}")
    return 1 if counts["errors"] else 0


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
