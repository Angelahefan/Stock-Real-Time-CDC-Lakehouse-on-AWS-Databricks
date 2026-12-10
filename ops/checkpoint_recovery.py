"""Phase 5: controlled checkpoint recovery (EH5).

Inspect / dry-run by default. Never deletes or overwrites a
checkpoint automatically: the rebuild always uses a NEW isolated
checkpoint path, the original is preserved for investigation, and
execution requires explicit approval plus an incident id.

The tool validates the request, verifies Bronze coverage for the
recovery interval, records the approved plan in
``ops.pipeline_runs``, and prints the exact parameters to start the
rebuilt stream (new checkpoint path + starting boundary). The stream
itself is started by the owning notebook/job — this tool never
starts a stream and never touches a checkpoint's contents.

Usage (Databricks job / notebook %run / spark-submit):
    python -m ops.checkpoint_recovery --stream silver \\
        --old-checkpoint /Volumes/asx_dev/ops/checkpoints/silver_events \\
        --new-checkpoint /Volumes/asx_dev/ops/checkpoints/silver_events_rec1 \\
        --start 2026-12-09T00:00:00Z --end 2026-12-10T00:00:00Z \\
        --boundary-value 42 --incident-id INC-2026-12-10-02
    # same, but actually record the approved plan:
    python -m ops.checkpoint_recovery ... --execute --approve \\
        --incident-id INC-2026-12-10-02

``--boundary-value`` is the starting boundary for the rebuilt
stream: Kafka topic-partition offsets JSON for Bronze
(``{"asx_index_5m":{"0":12345}}``), a Bronze Delta version for
Silver. Never mix offset formats.

Exit code 0 = plan printed / plan recorded, 1 = request rejected
(unsafe path, missing coverage, no approval), 2 = bad arguments.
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

from asx_index.errors import CheckpointError, sanitize_message
from asx_index.ops import exit_with_code, log_run
from asx_index.recovery import (
    read_bronze_source,
    validate_checkpoint_recovery,
)


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-checkpoint-recovery").getOrCreate()


def _path_exists(path: str) -> bool:
    """True when a checkpoint path already exists.

    On Databricks ``dbutils.fs.ls`` is used; locally
    ``os.path.exists``. A missing dbutils (local run) falls back to
    the local filesystem.
    """
    dbutils = globals().get("dbutils")
    if dbutils is not None:
        try:
            dbutils.fs.ls(path)
            return True
        except Exception:  # noqa: BLE001 - any ls failure means absent
            return False
    return os.path.exists(path)


def _parse_ts(raw: str) -> datetime:
    text = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp must be timezone-aware (UTC): {raw!r}")
    return parsed.astimezone(UTC)


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns a process exit code (0 ok, 1 rejected, 2 args)."""
    parser = argparse.ArgumentParser(
        description="Controlled checkpoint recovery: inspect by default; "
        "--execute records an approved rebuild plan with a new isolated "
        "checkpoint path. Never deletes or overwrites a checkpoint."
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument(
        "--stream", required=True, choices=("bronze", "silver")
    )
    parser.add_argument("--old-checkpoint", required=True)
    parser.add_argument("--new-checkpoint", required=True)
    parser.add_argument("--start", required=True, help="UTC ISO-8601")
    parser.add_argument("--end", required=True, help="UTC ISO-8601")
    parser.add_argument(
        "--boundary-value",
        required=True,
        help="Starting boundary: Kafka offsets JSON (Bronze) or Bronze "
        "Delta version (Silver).",
    )
    parser.add_argument("--incident-id", default=None)
    parser.add_argument(
        "--approve",
        action="store_true",
        help="Operator approval for this recovery.",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Record the approved plan in ops.pipeline_runs. Without "
        "it, only inspect/print (default).",
    )
    args = parser.parse_args(argv)

    try:
        start = _parse_ts(args.start)
        end = _parse_ts(args.end)
    except ValueError as exc:
        print(f"Invalid interval: {exc}", file=sys.stderr)
        return 2

    spark = _get_spark()
    # Coverage: Bronze must hold at least one bar in the interval,
    # otherwise the rebuild has nothing to replay from.
    try:
        read = read_bronze_source(spark, args.catalog, start, end)
        coverage_ok = len(read.present_bar_ts) > 0
        present = len(read.present_bar_ts)
    except Exception as exc:  # noqa: BLE001 - coverage unknown = unsafe
        print(
            f"Coverage check failed: {sanitize_message(str(exc))}",
            file=sys.stderr,
        )
        return 1

    try:
        plan = validate_checkpoint_recovery(
            stream=args.stream,
            old_path=args.old_checkpoint,
            new_path=args.new_checkpoint,
            start=start,
            end=end,
            incident_id=args.incident_id or "",
            boundary_value=args.boundary_value,
            new_path_exists=_path_exists(args.new_checkpoint),
            coverage_ok=coverage_ok,
            approved=args.approve,
            execute=args.execute,
        )
    except CheckpointError as exc:
        print(f"Recovery rejected: {sanitize_message(str(exc))}", file=sys.stderr)
        return 1

    print(f"checkpoint recovery plan ({'EXECUTE' if args.execute else 'dry-run'})")
    print(f"  stream={plan.stream} incident={plan.incident_id or 'none'}")
    print(f"  old checkpoint (preserved): {plan.old_path}")
    print(f"  new checkpoint (isolated): {plan.new_path}")
    print(f"  interval: {args.start}..{args.end} (Bronze bars: {present})")
    print(f"  starting boundary: {plan.boundary}={plan.boundary_value}")
    for step in plan.steps:
        print(f"  - {step}")
    if not args.execute:
        print("  writes: none (inspect/dry-run)")
        return 0

    # Record the approved plan; the stream itself is started by the
    # owning notebook/job with the parameters above.
    run_id = f"checkpoint-recovery:{plan.stream}:{plan.incident_id}"
    log_run(
        spark,
        args.catalog,
        "asx_index",
        "checkpoint_recovery",
        "SUCCEEDED",
        datetime.now(UTC),
        run_id=run_id,
        details=(
            f"stream={plan.stream} old={plan.old_path} "
            f"new={plan.new_path} boundary={plan.boundary}="
            f"{plan.boundary_value}"
        ),
    )
    print(f"  recorded in ops.pipeline_runs as {run_id}")
    print("  next: start the rebuilt stream from the notebook/job with")
    print(f"    checkpoint={plan.new_path}")
    print(f"    boundary {plan.boundary}={plan.boundary_value}")
    return 0


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
