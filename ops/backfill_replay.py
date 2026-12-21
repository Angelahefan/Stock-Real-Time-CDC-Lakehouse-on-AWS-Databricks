"""Phase 5: independent Historical Backfill (EH4).

Operator-approved, dry-run-first replay of a bounded UTC interval
from Bronze, Kafka or Yahoo through the SAME Phase 3 parse / DQ /
Silver MERGE and Phase 4 version-bound Gold gate as normal
streaming. It overrides ONLY the automatic age routing — never
validation, correction precedence or gates.

Dry-run (default) prints the plan and performs NO writes: no
Silver/Gold write, no run record, no work-item update. Execution
requires ``--execute`` plus ``--incident-id`` (explicit approval),
a free run lock, and verified source coverage.

Usage (Databricks job / notebook %run / spark-submit):
    python -m ops.backfill_replay --source bronze \\
        --start 2026-12-01T00:00:00Z --end 2026-12-02T00:00:00Z
    python -m ops.backfill_replay --source bronze \\
        --start 2026-12-01T00:00:00Z --end 2026-12-02T00:00:00Z \\
        --execute --incident-id INC-2026-12-10-01 --operator angela
    python -m ops.backfill_replay --source kafka --work-item-id hwi:... \\
        --start ... --end ... --execute --incident-id INC-...

Exit code 0 = plan printed / backfill succeeded, 1 = backfill failed
or blocked (lock, coverage, gate), 2 = bad arguments.
"""

import argparse
import os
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

from asx_index.errors import PipelineError, sanitize_message
from asx_index.ops import (
    exit_with_code,
    log_run,
    update_work_item_status,
)
from asx_index.recovery import (
    SourceRead,
    build_backfill_plan,
    execute_backfill,
    preview_backfill_conflicts,
    read_bronze_source,
    read_kafka_source,
    read_yahoo_source,
)
from asx_index.tables import (
    apply_gold_daily,
    apply_gold_fact,
    apply_gold_ma,
    build_silver_batch,
    merge_silver,
)


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-historical-backfill").getOrCreate()


def _get_secret(scope: str, key: str) -> str | None:
    """Read a secret from the Databricks scope, else the environment.

    On Databricks ``dbutils.secrets.get`` is used (the Bronze
    notebook's scope/key); locally the matching env var is used.
    The value is returned, never printed.
    """
    dbutils = globals().get("dbutils")
    if dbutils is not None:
        try:
            return dbutils.secrets.get(scope=scope, key=key)
        except Exception:  # noqa: BLE001 - missing scope/key means no secret
            return None
    return os.environ.get("KAFKA_SASL_PASSWORD")


def _parse_ts(raw: str) -> datetime:
    text = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp must be timezone-aware (UTC): {raw!r}")
    return parsed.astimezone(UTC)


def _write_run_fn(spark, catalog):
    """Adapter: run-row dict -> ``ops.pipeline_runs`` via log_run."""

    def write(row: dict) -> None:
        log_run(
            spark,
            catalog,
            row["pipeline"],
            row["task"],
            row["status"],
            row["started_at"],
            rows_in=row.get("rows_in", 0),
            rows_out=row.get("rows_out", 0),
            rows_rejected=row.get("rows_rejected", 0),
            error=row.get("error_message"),
            details=row.get("details"),
            run_id=row.get("run_id"),
            attempt=row.get("attempt", 1),
            ended_at=row.get("ended_at"),
            error_code=row.get("error_code"),
        )

    return write


def _existing_runs(spark, catalog: str, run_id: str) -> list[dict]:
    """Current pipeline_runs rows for one run id (lock check).

    Returns [] when the table does not exist yet (first backfill).
    """
    try:
        rows = spark.sql(
            f"""SELECT run_id, status FROM {catalog}.ops.pipeline_runs
                WHERE run_id = '{run_id}'"""
        ).collect()
    except Exception:  # noqa: BLE001 - table missing means no prior runs
        return []
    return [{"run_id": r["run_id"], "status": r["status"]} for r in rows]


def _apply_gold_fn(spark, catalog: str):
    """Dispatch one Gold consumer's gated apply."""
    applies = {
        "gold_fact": apply_gold_fact,
        "gold_daily": apply_gold_daily,
        "gold_ma": apply_gold_ma,
    }

    def apply(consumer: str) -> dict:
        return applies[consumer](spark, catalog)

    return apply


def _read_source_fn(spark, catalog: str, args) -> object:
    """Dispatch the plan's source to a real Spark reader."""

    def read(plan) -> SourceRead:
        if plan.source == "bronze":
            return read_bronze_source(spark, catalog, plan.start, plan.end)
        if plan.source == "kafka":
            return read_kafka_source(
                spark,
                args.kafka_topic,
                args.bootstrap_servers,
                plan.start,
                plan.end,
                username=args.kafka_username,
                password=_get_secret("asx-kafka", "sasl-password"),
                ca_location=args.kafka_ca_location,
            )
        return read_yahoo_source(spark, plan.symbol, plan.start, plan.end)

    return read


def _preview_fn(spark, catalog: str, run_id: str):
    """Conflict-preview adapter for the backfill dry-run (plan §9.2).

    Parses the batch with the SAME shared parse/DQ/classify path as
    ``merge_silver`` (``build_silver_batch`` — no second path),
    reads the current Silver rows for those keys, and returns the
    preview: which already-accepted rows the batch would change, with
    before/after values. Read-only; performs no writes.
    """
    from asx_index.tables import _read_silver_accepted

    def preview(read: SourceRead) -> dict:
        built = build_silver_batch(
            read.batch.collect(),
            approved_override=True,
            run_id=run_id,
        )
        accepted = _read_silver_accepted(spark, catalog, built.candidates)
        return preview_backfill_conflicts(built.candidates, accepted)

    return preview


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns a process exit code (0 ok, 1 failed, 2 args)."""
    parser = argparse.ArgumentParser(
        description="Operator-approved Historical Backfill: replay a "
        "bounded UTC interval through the shared parse/DQ/Silver/Gold "
        "path. Dry-run by default; --execute requires --incident-id."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument(
        "--source",
        required=True,
        choices=("bronze", "kafka", "yahoo"),
        help="Historical source (prefer retained Bronze).",
    )
    parser.add_argument("--symbol", default="^AXJO")
    parser.add_argument("--start", required=True, help="UTC ISO-8601, inclusive")
    parser.add_argument("--end", required=True, help="UTC ISO-8601, exclusive")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the plan; perform no writes (default).",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Explicit approval: actually run the backfill. Requires "
        "--incident-id.",
    )
    parser.add_argument(
        "--incident-id",
        default=None,
        help="Incident reference for the audit trail (required to execute).",
    )
    parser.add_argument(
        "--operator",
        default=None,
        help="Operator name for the audit trail.",
    )
    parser.add_argument(
        "--work-item-id",
        default=None,
        help="Queued ops.historical_work_items id to complete on success.",
    )
    parser.add_argument(
        "--kafka-topic", default="asx_index_5m", help="Kafka source topic."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="Kafka bootstrap (default: KAFKA_BOOTSTRAP_SERVERS env).",
    )
    parser.add_argument(
        "--kafka-username", default="avnadmin", help="Kafka SASL username."
    )
    parser.add_argument(
        "--kafka-ca-location",
        default="/Volumes/asx_dev/ops/schemas/ca.pem",
        help="Aiven CA PEM truststore location (Kafka source only).",
    )
    args = parser.parse_args(argv)
    if args.dry_run and args.execute:
        parser.error("choose one of --dry-run and --execute")
    if args.execute and not args.incident_id:
        parser.error("--execute requires --incident-id")

    try:
        plan = build_backfill_plan(
            source=args.source,
            symbol=args.symbol,
            start=_parse_ts(args.start),
            end=_parse_ts(args.end),
            incident_id=args.incident_id,
            operator=args.operator,
            work_item_id=args.work_item_id,
            execute=args.execute,
        )
    except ValueError as exc:
        print(f"Invalid backfill request: {exc}", file=sys.stderr)
        return 2

    spark = _get_spark()
    bootstrap = args.bootstrap_servers or os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    args.bootstrap_servers = bootstrap
    try:
        result = execute_backfill(
            plan,
            catalog=args.catalog,
            read_source=_read_source_fn(spark, args.catalog, args),
            merge_silver_fn=lambda batch, catalog, run_id, approved_override: (
                merge_silver(
                    batch,
                    catalog,
                    run_id=run_id,
                    approved_override=approved_override,
                    spark=spark,
                )
            ),
            apply_gold_fn=_apply_gold_fn(spark, args.catalog),
            write_run_fn=_write_run_fn(spark, args.catalog),
            existing_runs=_existing_runs(spark, args.catalog, plan.replay_id),
            preview_fn=_preview_fn(spark, args.catalog, plan.replay_id),
            update_work_item_fn=lambda work_item_id, status, **kw: (
                update_work_item_status(
                    spark, args.catalog, work_item_id, status, **kw
                )
            ),
        )
    except PipelineError as exc:
        print(f"Backfill blocked: {sanitize_message(str(exc))}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - surface any failure visibly
        print(f"Backfill failed: {sanitize_message(str(exc))}", file=sys.stderr)
        return 1

    if plan.dry_run:
        print(f"dry-run plan for {plan.replay_id}")
        print(f"  source={plan.source} interval={args.start}..{args.end}")
        print(
            f"  coverage: present={result['present_count']} "
            f"expected={result['expected_count']} "
            f"missing={len(result['missing_slots'])} "
            f"ok={result['coverage_ok']}"
        )
        if result["missing_slots"]:
            print(f"  missing slots: {result['missing_slots'][:10]}")
        preview = result.get("conflict_preview") or {}
        changes = preview.get("would_change") or []
        print(
            f"  conflict preview: {preview.get('would_change_count', 0)} "
            "accepted row(s) would change, "
            f"{preview.get('insert_count', 0)} new, "
            f"{preview.get('stale_count', 0)} stale, "
            f"{preview.get('conflict_count', 0)} conflict(s)"
        )
        for entry in changes[:10]:
            before, after = entry["before"], entry["after"]
            print(
                f"    {entry['symbol']}|{entry['bar_ts']}: "
                f"close {before['close']}->{after['close']} "
                f"(offset {before['offset']}->{after['offset']}, "
                f"source {after['topic']})"
            )
        if len(changes) > 10:
            print(f"    ... and {len(changes) - 10} more")
        for conflict in preview.get("conflicts") or []:
            print(
                f"    CONFLICT {conflict['symbol']}|{conflict['bar_ts']}: "
                f"{conflict['reason']}"
            )
        print("  writes: none (dry-run)")
    else:
        print(f"backfill succeeded: {plan.replay_id}")
        print(f"  silver: {result['silver']}")
        preview = result.get("conflict_preview") or {}
        if preview.get("would_change_count"):
            print(
                f"  accepted rows changed: {preview['would_change_count']} "
                "(before/after values recorded in the run row)"
            )
        for consumer, summary in result["gold"].items():
            print(f"  {consumer}: {summary}")
        if result["missing_slots"]:
            print(
                f"  WARNING: {len(result['missing_slots'])} missing slot(s) "
                "in the interval (holidays/shortened sessions); recorded "
                "in the run row for Phase 6 reconciliation, nothing "
                "fabricated."
            )
    return 0


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
