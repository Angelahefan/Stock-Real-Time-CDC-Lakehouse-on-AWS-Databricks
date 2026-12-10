"""Phase 4: DQ publication gate entrypoint (DQ6).

Re-evaluates a Gold candidate for one consumer against the exact Silver
CDF version range it was computed from, persists the decision to
``ops.dq_gate_results``, and exits non-zero on FAIL/ERROR so a job fails
loudly instead of publishing unchecked data.

The gate decision is bound to the candidate fingerprint, so a gate
evaluated for one candidate can never authorize a different publish:
the Gold notebooks gate inside ``apply_gold_*`` (prepare -> gate ->
publish) with the same ``prepare_gold_candidate`` used here.

Usage (Databricks job / notebook %run / spark-submit):
    python -m ops.dq_gate --consumer gold_fact \
        --version-start 12 --version-end 15 --catalog asx_dev
    python -m ops.dq_gate --consumer gold_daily \
        --version-start 0 --version-end 15   # 0 = bootstrap snapshot

Exit code 0 = PASS, 1 = FAIL or ERROR, 2 = bad arguments.
"""

import argparse
import sys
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

from asx_index.dq import GATE_PASS
from asx_index.ops import exit_with_code
from asx_index.tables import gold_candidate_rows, prepare_gold_candidate


def _get_spark():  # pragma: no cover - Databricks runtime only
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    return SparkSession.builder.appName("asx-dq-gate").getOrCreate()


def main(argv: list[str] | None = None) -> int:
    """Entrypoint. Returns a process exit code (0 PASS, 1 FAIL/ERROR)."""
    parser = argparse.ArgumentParser(
        description="Evaluate the Gold publication gate for one consumer "
        "over an exact Silver CDF version range."
    )
    parser.add_argument(
        "--consumer",
        required=True,
        choices=("gold_fact", "gold_daily", "gold_ma"),
        help="Gold consumer to gate.",
    )
    parser.add_argument(
        "--version-start",
        required=True,
        type=int,
        help="First Silver CDF version consumed (0 = bootstrap snapshot).",
    )
    parser.add_argument(
        "--version-end",
        required=True,
        type=int,
        help="Last Silver CDF version consumed (current Silver version).",
    )
    parser.add_argument("--catalog", default="asx_dev")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)

    if args.version_start < 0 or args.version_end < args.version_start:
        parser.error(
            "--version-start must be >= 0 and --version-end >= --version-start"
        )
    spark = _get_spark()
    rows, bars = gold_candidate_rows(
        spark, args.catalog, args.consumer, args.version_start, args.version_end
    )
    candidate = prepare_gold_candidate(
        spark,
        args.catalog,
        args.consumer,
        args.version_start,
        args.version_end,
        rows,
        bars=bars,
    )
    decision = candidate.decision
    assert decision is not None
    print(
        f"gate {decision.status} consumer={args.consumer} "
        f"versions=[{args.version_start}..{args.version_end}] "
        f"gate_id={decision.gate_id} rows={len(rows)}"
    )
    if decision.failed_checks:
        print(f"failed checks: {'; '.join(decision.failed_checks)}")
    if args.run_id:
        print(f"run_id={args.run_id}")
    return 0 if decision.status == GATE_PASS else 1


if __name__ == "__main__":
    exit_with_code(main(), is_script="__file__" in globals())
