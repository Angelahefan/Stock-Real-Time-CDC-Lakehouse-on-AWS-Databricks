"""Operational helpers: Ops tables, run logging, alerts, SQL retries.

Phase 1: interface stub only. Run logging / alerting are implemented in
Phase 5 (Error Handling) and Phase 6 (Monitoring).
"""

from __future__ import annotations

from typing import Any


def ensure_ops_tables(spark: Any, catalog: str) -> None:
    """Create the Ops tables if they do not exist.

    Raises NotImplementedError until Phase 5 implements it.
    """
    raise NotImplementedError("ensure_ops_tables is implemented in Phase 5")


def log_run(
    spark: Any,
    ops: str,
    pipeline: str,
    task: str,
    status: str,
    started_at: Any,
    rows_in: int = 0,
    rows_out: int = 0,
    rows_rejected: int = 0,
    batch_id: int | None = None,
    error: str | None = None,
    details: str | None = None,
) -> None:
    """Write one run record to ops.pipeline_runs.

    Raises NotImplementedError until Phase 5 implements it.
    """
    raise NotImplementedError("log_run is implemented in Phase 5")


def raise_alert(spark: Any, ops: str, alert_type: str, message: str) -> None:
    """Write a deduplicated alert to ops.alerts.

    Raises NotImplementedError until Phase 6 implements it.
    """
    raise NotImplementedError("raise_alert is implemented in Phase 6")
