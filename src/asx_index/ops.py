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
from datetime import UTC, datetime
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


# ---------------------------------------------------------------------------
# Phase 4 Ops tables and writers (ADR-005 §6.5–6.7)
# ---------------------------------------------------------------------------


def ensure_dq_tables(spark: Any, catalog: str) -> None:
    """Create the Phase 4-owned Ops tables if they do not exist.

    ``ops.quarantine`` (§6.5), ``ops.dq_results`` (§6.6) and
    ``ops.dq_gate_results`` (§6.7). Column sets follow the ADR contract
    exactly — the phase-4 plan §6 lists additional recommended fields
    that are not added as columns; rule-set/batch context is encoded in
    the deterministic evaluation/gate ids instead.
    """
    sql = spark.sql  # type: ignore[attr-defined]
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.quarantine (
            quarantine_id STRING NOT NULL, topic STRING, partition INT,
            offset BIGINT, raw_value BINARY, failed_rules ARRAY<STRING>,
            error_details STRING, detected_at TIMESTAMP,
            status STRING, reprocessed_at TIMESTAMP
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.dq_results (
            evaluation_id STRING NOT NULL, run_id STRING,
            dataset STRING NOT NULL, rule_name STRING NOT NULL,
            evaluated_rows BIGINT NOT NULL, failed_rows BIGINT NOT NULL,
            rejected_rows BIGINT NOT NULL, evaluated_at TIMESTAMP NOT NULL,
            status STRING NOT NULL
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.dq_gate_results (
            gate_id STRING NOT NULL, consumer_name STRING NOT NULL,
            source_version_start BIGINT NOT NULL,
            source_version_end BIGINT NOT NULL,
            candidate_id STRING NOT NULL, status STRING NOT NULL,
            evaluated_at TIMESTAMP NOT NULL, published_at TIMESTAMP
        ) USING DELTA"""
    )


def write_quarantine_rows(spark: Any, catalog: str, rows: list[dict]) -> None:
    """MERGE quarantine rows by quarantine_id.

    ``WHEN NOT MATCHED THEN INSERT`` only: a retry never overwrites the
    original raw payload or review history.
    """
    if not rows:
        return
    df = spark.createDataFrame(rows)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("quarantine_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.quarantine AS t
            USING quarantine_batch AS s
            ON t.quarantine_id = s.quarantine_id
            WHEN NOT MATCHED THEN INSERT *"""
    )


def write_dq_results(spark: Any, catalog: str, rows: list[dict]) -> None:
    """MERGE DQ metric rows by evaluation_id.

    A replay replaces the metrics for the same evaluation instead of
    double-counting (ADR-005 §6.6).
    """
    if not rows:
        return
    df = spark.createDataFrame(rows)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("dq_results_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.dq_results AS t
            USING dq_results_batch AS s
            ON t.evaluation_id = s.evaluation_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


def write_gate_result(spark: Any, catalog: str, decision: Any) -> None:
    """MERGE one gate decision into ``ops.dq_gate_results`` by gate_id.

    ``published_at`` is never set by this write (it is set by
    :func:`mark_gate_published` only after the target write succeeds),
    and a re-write never clobbers an already-set ``published_at``.
    The ADR gate table has no ``run_id`` column; run context lives in
    the caller's run record (Phase 5 ``ops.pipeline_runs``).
    """
    from datetime import UTC, datetime

    evaluated = decision.evaluated_at
    if evaluated is None:
        evaluated = datetime.now(UTC)
    df = spark.createDataFrame(  # type: ignore[attr-defined]
        [
            {
                "gate_id": decision.gate_id,
                "consumer_name": decision.consumer,
                "source_version_start": decision.version_start,
                "source_version_end": decision.version_end,
                "candidate_id": decision.candidate_id,
                "status": decision.status,
                "evaluated_at": evaluated,
                "published_at": None,
            }
        ]
    )
    df.createOrReplaceTempView("dq_gate_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.dq_gate_results AS t
            USING dq_gate_batch AS s
            ON t.gate_id = s.gate_id
            WHEN MATCHED THEN UPDATE SET
              t.consumer_name = s.consumer_name,
              t.source_version_start = s.source_version_start,
              t.source_version_end = s.source_version_end,
              t.candidate_id = s.candidate_id,
              t.status = s.status,
              t.evaluated_at = s.evaluated_at
            WHEN NOT MATCHED THEN INSERT *"""
    )


def mark_gate_published(
    spark: Any, catalog: str, gate_id: str, published_at: datetime
) -> None:
    """Set ``published_at`` on a PASS gate row after the target write.

    Only a PASS row is marked; FAIL/ERROR rows never get a publication
    timestamp.
    """
    stamp = published_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(  # type: ignore[attr-defined]
        f"""UPDATE {catalog}.ops.dq_gate_results
            SET published_at = TIMESTAMP '{stamp}'
            WHERE gate_id = '{gate_id}' AND status = 'PASS'"""
    )


def update_quarantine_status(
    spark: Any,
    catalog: str,
    quarantine_id: str,
    new_status: str,
    *,
    reprocessed_at: Any | None = None,
    error_details: str | None = None,
) -> None:
    """Transition one quarantine row, validating the transition first.

    Reads the current status, validates it with
    ``dq.validate_quarantine_transition``, then updates. Raises
    ValueError on an illegal transition.
    """
    from asx_index.dq import validate_quarantine_transition

    rows = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT status FROM {catalog}.ops.quarantine
            WHERE quarantine_id = '{quarantine_id}'"""
    ).collect()
    if not rows:
        raise ValueError(f"unknown quarantine_id: {quarantine_id!r}")
    validate_quarantine_transition(rows[0]["status"], new_status)
    set_parts = [f"status = '{new_status}'"]
    if reprocessed_at is not None:
        if isinstance(reprocessed_at, datetime):
            stamp = reprocessed_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
        else:
            stamp = str(reprocessed_at)
        set_parts.append(f"reprocessed_at = TIMESTAMP '{stamp}'")
    if error_details is not None:
        escaped = error_details.replace("'", "''")
        set_parts.append(f"error_details = '{escaped}'")
    spark.sql(  # type: ignore[attr-defined]
        f"""UPDATE {catalog}.ops.quarantine
            SET {", ".join(set_parts)}
            WHERE quarantine_id = '{quarantine_id}'"""
    )
