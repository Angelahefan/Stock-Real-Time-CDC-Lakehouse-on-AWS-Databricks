"""Operational helpers: Ops tables, run logging, alerts, SQL retries.

Phase 3: implements the Phase 3-owned Ops contracts — ``ops.watermarks``
and ``ops.historical_work_items`` (ADR-005) — plus the pure work-item
status-transition rules. Run logging (``log_run``) is implemented in
Phase 5 (Error Handling); alerting (``raise_alert``) in Phase 6
(Monitoring). The remaining Ops tables (quarantine, dq_results,
dq_gate_results, pipeline_runs, freshness/integrity/reconciliation
results, alerts) are created by their owning phases.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from asx_index.tables import historical_work_item_id

# Work-item statuses (ADR-005 §6.4). COMPLETED requires verified
# downstream Silver/Gold and cursor outcomes — set only by Phase 5.
WORK_ITEM_PENDING = "PENDING"
WORK_ITEM_APPROVED = "APPROVED"
WORK_ITEM_RUNNING = "RUNNING"
WORK_ITEM_COMPLETED = "COMPLETED"
WORK_ITEM_FAILED = "FAILED"
WORK_ITEM_UNRECOVERABLE = "UNRECOVERABLE"

WORK_ITEM_STATUSES = (
    WORK_ITEM_PENDING,
    WORK_ITEM_APPROVED,
    WORK_ITEM_RUNNING,
    WORK_ITEM_COMPLETED,
    WORK_ITEM_FAILED,
    WORK_ITEM_UNRECOVERABLE,
)

# Allowed status transitions. No transition out of a terminal state.
WORK_ITEM_TRANSITIONS: dict[str, frozenset[str]] = {
    WORK_ITEM_PENDING: frozenset(
        {WORK_ITEM_APPROVED, WORK_ITEM_FAILED, WORK_ITEM_UNRECOVERABLE}
    ),
    WORK_ITEM_APPROVED: frozenset({WORK_ITEM_RUNNING, WORK_ITEM_FAILED}),
    WORK_ITEM_RUNNING: frozenset({WORK_ITEM_COMPLETED, WORK_ITEM_FAILED}),
    WORK_ITEM_FAILED: frozenset({WORK_ITEM_RUNNING}),
    WORK_ITEM_COMPLETED: frozenset(),
    WORK_ITEM_UNRECOVERABLE: frozenset(),
}


def validate_work_item_transition(old: str, new: str) -> None:
    """Raise ValueError on an illegal work-item status transition."""
    if old not in WORK_ITEM_STATUSES or new not in WORK_ITEM_STATUSES:
        raise ValueError(f"unknown work-item status: {old!r} -> {new!r}")
    if new not in WORK_ITEM_TRANSITIONS[old]:
        raise ValueError(
            f"illegal work-item transition: {old!r} -> {new!r}"
        )


@dataclass(frozen=True)
class HistoricalWorkItem:
    """One durable historical work item (ADR-005 §6.4).

    A valid bar older than 24 hours (effective age) is routed here — a
    routing decision, not a quality failure. Never quarantined merely
    for age.
    """

    work_item_id: str
    symbol: str
    bar_ts: datetime
    topic: str
    partition: int
    offset: int
    detected_at: datetime
    status: str = WORK_ITEM_PENDING
    approved_by: str | None = None
    replay_run_id: str | None = None
    completed_at: datetime | None = None
    error_details: str | None = None

    @classmethod
    def from_source(
        cls,
        *,
        symbol: str,
        bar_ts: datetime,
        topic: str,
        partition: int,
        offset: int,
        detected_at: datetime,
        error_details: str | None = None,
    ) -> HistoricalWorkItem:
        """Build a PENDING work item with its stable source-derived id."""
        return cls(
            work_item_id=historical_work_item_id(topic, partition, offset),
            symbol=symbol,
            bar_ts=bar_ts,
            topic=topic,
            partition=partition,
            offset=offset,
            detected_at=detected_at,
            error_details=error_details,
        )


def ensure_ops_tables(spark: Any, catalog: str) -> None:
    """Create the Phase 3-owned Ops tables if they do not exist.

    Only ``ops.watermarks`` and ``ops.historical_work_items`` (ADR-005).
    Other Ops tables are created by their owning phases (4–6).
    """
    sql = spark.sql  # type: ignore[attr-defined]
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.watermarks (
            consumer_name STRING NOT NULL,
            last_committed_version BIGINT NOT NULL,
            updated_at TIMESTAMP NOT NULL,
            run_id STRING,
            status STRING NOT NULL
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.historical_work_items (
            work_item_id STRING NOT NULL,
            symbol STRING NOT NULL,
            bar_ts TIMESTAMP NOT NULL,
            topic STRING NOT NULL,
            partition INT NOT NULL,
            offset BIGINT NOT NULL,
            detected_at TIMESTAMP NOT NULL,
            status STRING NOT NULL,
            approved_by STRING,
            replay_run_id STRING,
            completed_at TIMESTAMP,
            error_details STRING
        ) USING DELTA"""
    )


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
