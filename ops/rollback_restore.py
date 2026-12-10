"""Phase 5: reviewed Delta restore (EH7).

Read-only history and impact analysis by default. A forward
correction is preferred for bounded wrong records; Delta RESTORE is
reserved for reviewed incidents with an available known-good
version. Execution requires the table + version, paused writers and
explicit approval. A restore is a NEW Delta commit — it does not
automatically restore Gold or streaming checkpoints, so the plan
lists the downstream reconciliation required afterwards, and the
pre-restore version is recorded as the rollback-of-rollback.

Usage (Databricks job / notebook %run / spark-submit):
    python -m ops.rollback_restore --table silver.asx_index_5m \\
        --version 41 --incident-id INC-2026-12-10-03
    python -m ops.rollback_restore --table silver.asx_index_5m \\
        --version 41 --incident-id INC-2026-12-10-03 \\
        --execute --approve --writers-paused

Exit code 0 = analysis printed / restore executed, 1 = request
rejected (bad table/version, no approval, writers running),
2 = bad arguments.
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

from asx_index.errors import RestoreError, sanitize_message
from asx_index.ops import exit_with_code, log_run
from asx_index.recovery import (
    plan_restore,
    validate_restore_execution,
)
from asx_index.tables import get_cdf_cursor


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-rollback-restore").getOrCreate()


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns a process exit code (0 ok, 1 rejected, 2 args)."""
    parser = argparse.ArgumentParser(
        description="Reviewed Delta restore: impact analysis by default; "
        "--execute restores one approved table/version. Never runs "
        "VACUUM during investigation."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument(
        "--table",
        required=True,
        help="Table to restore, e.g. silver.asx_index_5m.",
    )
    parser.add_argument(
        "--version", required=True, type=int, help="Known-good version."
    )
    parser.add_argument("--incident-id", required=True)
    parser.add_argument(
        "--approve",
        action="store_true",
        help="Operator approval for this exact table/version.",
    )
    parser.add_argument(
        "--writers-paused",
        action="store_true",
        help="Confirm the affected writers are paused.",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Actually run RESTORE. Without it, only analyze (default).",
    )
    args = parser.parse_args(argv)

    spark = _get_spark()
    full_table = f"{args.catalog}.{args.table}"
    try:
        history = spark.sql(f"DESCRIBE HISTORY {full_table}").collect()
        versions = [int(r["version"]) for r in history]
    except Exception as exc:  # noqa: BLE001 - history unavailable
        print(
            f"Cannot read Delta history for {full_table}: "
            f"{sanitize_message(str(exc))}",
            file=sys.stderr,
        )
        return 1
    cursors = {}
    for consumer in ("gold_fact", "gold_daily", "gold_ma"):
        try:
            cursors[consumer] = get_cdf_cursor(spark, consumer, args.catalog)
        except Exception:  # noqa: BLE001 - uninitialized consumer = None
            cursors[consumer] = None

    try:
        plan = plan_restore(
            table=args.table,
            target_version=args.version,
            history_versions=versions,
            consumer_cursors=cursors,
            incident_id=args.incident_id,
        )
    except RestoreError as exc:
        print(f"Restore rejected: {sanitize_message(str(exc))}", file=sys.stderr)
        return 1

    print(f"restore impact analysis for {full_table}")
    print(f"  target version: {plan.target_version} "
          f"(current: {plan.current_version})")
    print(f"  commits undone: {plan.commits_undone}")
    print(f"  affected consumers: {', '.join(plan.affected_consumers)}")
    print(f"  rollback-of-rollback version: {plan.rollback_version}")
    print("  reconciliation required afterwards:")
    for item in plan.reconciliation:
        print(f"  - {item}")
    if not args.execute:
        print("  writes: none (analysis only)")
        return 0

    try:
        validate_restore_execution(
            plan, approved=args.approve, writers_paused=args.writers_paused
        )
    except RestoreError as exc:
        print(f"Restore rejected: {sanitize_message(str(exc))}", file=sys.stderr)
        return 1

    spark.sql(
        f"RESTORE TABLE {full_table} TO VERSION AS OF {plan.target_version}"
    )
    run_id = (
        f"restore:{args.table}:{plan.target_version}:{plan.incident_id}"
    )
    log_run(
        spark,
        args.catalog,
        "asx_index",
        "rollback_restore",
        "SUCCEEDED",
        datetime.now(UTC),
        run_id=run_id,
        details=(
            f"table={full_table} restored_to={plan.target_version} "
            f"from={plan.current_version} "
            f"rollback_version={plan.rollback_version} "
            f"affected={','.join(plan.affected_consumers)}"
        ),
    )
    print(f"restore executed: {full_table} -> version {plan.target_version}")
    print(f"  recorded in ops.pipeline_runs as {run_id}")
    print("  next: perform the reconciliation listed above, then resume writers")
    return 0


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
