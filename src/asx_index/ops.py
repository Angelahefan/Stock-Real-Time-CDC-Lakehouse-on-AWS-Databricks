"""Operational helpers: Ops tables, run logging, alerts, SQL retries.

Phase 3: implements the Phase 3-owned Ops contracts — ``ops.watermarks``
and ``ops.historical_work_items`` (ADR-005) — plus the pure work-item
status-transition rules. Phase 5: ``ops.pipeline_runs`` (ADR-005 §6.8),
structured run logging (``log_run`` / ``safe_log_run``) and work-item
status updates; the error taxonomy and retry helpers live in
``asx_index.errors`` and are re-exported here. Alerting
(``raise_alert``) is Phase 6 (Monitoring). The remaining Ops tables
(quarantine, dq_results, dq_gate_results, freshness/integrity/
reconciliation results, alerts) are created by their owning phases.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from asx_index.errors import (
    DATA_INVALID,
    DQ_GATE_FAILURE,
    PipelineError,
    classify_exception,
    is_transient_delta_error,
    sanitize_message,
    sanitize_metadata,
    with_delta_retry,
)
from asx_index.tables import HISTORICAL_PENDING, historical_work_item_id

# Re-exported so callers can use one import surface for the Phase 5
# error/retry API (the implementation lives in asx_index.errors to
# avoid an import cycle: tables.py also needs the retry helper).
__all__ = [
    "DATA_INVALID",
    "DQ_GATE_FAILURE",
    "HISTORICAL_PENDING",
    "WORK_ITEM_APPROVED",
    "WORK_ITEM_COMPLETED",
    "WORK_ITEM_FAILED",
    "WORK_ITEM_PENDING",
    "WORK_ITEM_RUNNING",
    "WORK_ITEM_STATUSES",
    "WORK_ITEM_TRANSITIONS",
    "WORK_ITEM_UNRECOVERABLE",
    "HistoricalWorkItem",
    "PipelineError",
    "classify_exception",
    "exit_with_code",
    "is_transient_delta_error",
    "raise_alert",
    "sanitize_message",
    "sanitize_metadata",
    "set_alert_status",
    "validate_work_item_transition",
    "with_delta_retry",
]


def exit_with_code(code: int, is_script: bool) -> None:
    """End a CLI entrypoint with an exit code, safely on both runtimes.

    A plain ``python ops/foo.py`` run needs ``SystemExit`` so the shell
    sees the exit code. Databricks serverless ``spark_python_task``
    runs the file via ``exec()``, where a raised ``SystemExit`` — even
    code 0 — fails the task (observed 2026-12-10: the integration-test
    job failed with ``SystemExit: 0`` although all 8 checks had
    passed and ``main()`` had returned 0). Under ``exec()`` there is
    no ``__file__``, so callers pass
    ``is_script="__file__" in globals()`` from their own ``__main__``
    block. Under ``exec()`` a non-zero code raises ``RuntimeError``
    instead, so the task still fails visibly.
    """
    if is_script:
        raise SystemExit(code)
    if code != 0:
        raise RuntimeError(f"exited with code {code}")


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


def ensure_pipeline_runs_table(spark: Any, catalog: str) -> None:
    """Create the Phase 5-owned ``ops.pipeline_runs`` table (ADR-005 §6.8).

    One row per (run_id, attempt_id): a retry is a new attempt row,
    never a merge into the failed attempt's row, so the original
    failure history is preserved.
    """
    sql = spark.sql  # type: ignore[attr-defined]
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.pipeline_runs (
            run_id STRING NOT NULL,
            attempt_id STRING NOT NULL,
            pipeline STRING NOT NULL,
            task STRING NOT NULL,
            status STRING NOT NULL,
            started_at TIMESTAMP NOT NULL,
            ended_at TIMESTAMP,
            rows_in BIGINT,
            rows_out BIGINT,
            rows_rejected BIGINT,
            error_code STRING,
            error_message STRING
        ) USING DELTA"""
    )


# Valid pipeline_runs statuses (ADR-005 §6.8).
RUN_STATUSES = frozenset(
    {
        "STARTED",
        "RETRYING",
        "SUCCEEDED",
        "FAILED",
        "RECOVERING",
        "RECOVERED",
        "SKIPPED",
    }
)

#: Statuses that mean a run is still holding its run lock (plan §9.3).
ACTIVE_RUN_STATUSES = frozenset({"STARTED", "RETRYING", "RUNNING", "RECOVERING"})


def run_attempt_ids(
    *,
    pipeline: str,
    task: str,
    started_at: Any,
    attempt: int = 1,
    run_id: str | None = None,
) -> tuple[str, str]:
    """Deterministic (run_id, attempt_id) for a run record.

    When the caller supplies no ``run_id``, it is derived from
    pipeline + task + start time, so a retried log call for the same
    attempt replaces (MERGE) instead of duplicating. ``attempt_id``
    is ``{run_id}:attempt-{n}`` unless supplied explicitly.
    """
    if run_id is None:
        if isinstance(started_at, datetime):
            stamp = started_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            stamp = str(started_at)
        run_id = f"{pipeline}:{task}:{stamp}"
    return run_id, f"{run_id}:attempt-{attempt}"


def pipeline_run_row(
    *,
    pipeline: str,
    task: str,
    status: str,
    started_at: Any,
    run_id: str | None = None,
    attempt_id: str | None = None,
    attempt: int = 1,
    ended_at: Any | None = None,
    rows_in: int = 0,
    rows_out: int = 0,
    rows_rejected: int = 0,
    error_code: str | None = None,
    error_message: str | None = None,
    batch_id: int | None = None,
    details: str | None = None,
) -> dict[str, Any]:
    """Build one ADR-005 §6.8 pipeline_runs row (pure, testable).

    ``error_message`` and ``details`` are sanitized here — a caller
    that logs a raw exception never leaks a token or password into
    the table. ``batch_id``/``details`` are folded into the message
    (the ADR table has no columns for them).
    """
    if status not in RUN_STATUSES:
        raise ValueError(f"unknown pipeline_runs status: {status!r}")
    resolved_run_id, resolved_attempt_id = run_attempt_ids(
        pipeline=pipeline,
        task=task,
        started_at=started_at,
        attempt=attempt,
        run_id=run_id,
    )
    if attempt_id is not None:
        resolved_attempt_id = attempt_id
    message_parts = []
    if error_message:
        message_parts.append(sanitize_message(error_message))
    if details:
        message_parts.append(sanitize_message(details))
    if batch_id is not None:
        message_parts.append(f"batch_id={batch_id}")
    return {
        "run_id": resolved_run_id,
        "attempt_id": resolved_attempt_id,
        "pipeline": pipeline,
        "task": task,
        "status": status,
        "started_at": started_at,
        "ended_at": ended_at,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "rows_rejected": rows_rejected,
        "error_code": error_code,
        "error_message": "; ".join(message_parts) if message_parts else None,
    }


@with_delta_retry()
def write_pipeline_run(spark: Any, catalog: str, row: dict[str, Any]) -> None:
    """MERGE one pipeline_runs row by (run_id, attempt_id).

    Updates the state of one attempt only; distinct attempts are
    never merged into one row, so failure history is preserved.
    Explicit ``PIPELINE_RUNS_SCHEMA`` (audit M1): ``ended_at``,
    ``error_code`` and ``error_message`` are usually all None.
    """
    from asx_index.schema import PIPELINE_RUNS_SCHEMA

    df = spark.createDataFrame([row], schema=PIPELINE_RUNS_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("pipeline_run_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.pipeline_runs AS t
            USING pipeline_run_batch AS s
            ON t.run_id = s.run_id AND t.attempt_id = s.attempt_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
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
    *,
    run_id: str | None = None,
    attempt_id: str | None = None,
    attempt: int = 1,
    ended_at: Any | None = None,
    error_code: str | None = None,
) -> dict[str, Any]:
    """Write one run record to ops.pipeline_runs (Phase 5).

    ``ops`` is the catalog (e.g. ``asx_dev``). The returned row dict
    is the exact row written. Raises ValueError on an unknown status.
    Logging failures propagate to the caller — use
    :func:`safe_log_run` when a logging failure must not mask the
    original exception.
    """
    ensure_pipeline_runs_table(spark, ops)
    row = pipeline_run_row(
        pipeline=pipeline,
        task=task,
        status=status,
        started_at=started_at,
        run_id=run_id,
        attempt_id=attempt_id,
        attempt=attempt,
        ended_at=ended_at,
        rows_in=rows_in,
        rows_out=rows_out,
        rows_rejected=rows_rejected,
        error_code=error_code,
        error_message=error,
        batch_id=batch_id,
        details=details,
    )
    write_pipeline_run(spark, ops, row)
    return row


def run_duration_ms(started_at: Any, ended_at: Any) -> int | None:
    """Duration of a run in whole milliseconds (M2).

    Returns None when either timestamp is missing or unparseable.
    The ADR pipeline_runs table has no duration column, so callers
    record the value in the run details (and it is derivable in SQL
    from started_at/ended_at); this helper keeps the computation in
    one tested place instead of scattered across entrypoints.
    """
    if started_at is None or ended_at is None:
        return None
    if not isinstance(started_at, datetime) or not isinstance(ended_at, datetime):
        return None
    return max(0, int((ended_at - started_at).total_seconds() * 1000))


def safe_log_run(*args: Any, **kwargs: Any) -> dict[str, Any] | None:
    """Like :func:`log_run`, but a logging failure never raises.

    On failure prints a sanitized fallback line to stderr and returns
    None, so the original exception the caller is handling survives.
    Returns the written row dict on success.
    """
    try:
        return log_run(*args, **kwargs)
    except Exception as exc:  # noqa: BLE001 - logging must not mask errors
        message = sanitize_message(str(exc))
        print(
            f"WARNING: pipeline_runs log failed (original error "
            f"preserved): {message}",
            file=sys.stderr,
        )
        return None


def update_work_item_status(
    spark: Any,
    catalog: str,
    work_item_id: str,
    new_status: str,
    *,
    replay_run_id: str | None = None,
    error_details: str | None = None,
    completed_at: Any | None = None,
) -> None:
    """Transition one historical work item, validating first.

    Reads the current status, validates it with
    :func:`validate_work_item_transition`, then updates. Raises
    ValueError on an illegal transition (e.g. completing an item
    that was never approved/running). COMPLETED is set only by the
    Phase 5 backfill after verified Silver/Gold outcomes.
    """
    rows = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT status FROM {catalog}.ops.historical_work_items
            WHERE work_item_id = '{work_item_id}'"""
    ).collect()
    if not rows:
        raise ValueError(f"unknown work_item_id: {work_item_id!r}")
    validate_work_item_transition(rows[0]["status"], new_status)
    set_parts = [f"status = '{new_status}'"]
    if replay_run_id is not None:
        set_parts.append(f"replay_run_id = '{replay_run_id}'")
    if error_details is not None:
        escaped = error_details.replace("'", "''")
        set_parts.append(f"error_details = '{escaped}'")
    if completed_at is not None:
        if isinstance(completed_at, datetime):
            stamp = completed_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
        else:
            stamp = str(completed_at)
        set_parts.append(f"completed_at = TIMESTAMP '{stamp}'")
    spark.sql(  # type: ignore[attr-defined]
        f"""UPDATE {catalog}.ops.historical_work_items
            SET {", ".join(set_parts)}
            WHERE work_item_id = '{work_item_id}'"""
    )


def _sql_literal(value: str) -> str:
    """Escape a string for interpolation into a SQL string literal.

    Doubles single quotes (the SQL escaping rule); callers must still
    only interpolate values, never SQL fragments.
    """
    return value.replace("'", "''")


def raise_alert(
    spark: Any,
    ops: str,
    alert_type: str,
    message: str,
    *,
    dataset: str | None = None,
    entity: str | None = None,
    run_id: str | None = None,
    source_check_id: str | None = None,
    details: str | None = None,
    now: datetime | None = None,
    dedup_hours: int = 24,
) -> dict[str, Any]:
    """Write a deduplicated alert to ``ops.alerts`` (Phase 6).

    ``alert_type`` must be one of the plan §9 catalog types (see
    ``asx_index.monitoring.ALERT_TYPES``); the severity comes from
    the catalog. ``entity`` identifies what the alert is about
    (dataset, consumer, trading date, work item); the dedup key is
    ``{alert_type}:{entity}``. Within the 24-hour dedup window an
    already-OPEN alert is *updated* (occurrence_count + 1,
    last_seen_at = now) instead of inserting a duplicate row; after
    the window a new incident row is created. The alert id is
    deterministic per incident window so a retried evaluation never
    double-counts. Message/details are sanitized (no secrets).

    Alerts only write a row — they never execute a backfill, a
    restore, or any other recovery action.
    """
    from asx_index.monitoring import ALERT_TYPES

    if alert_type not in ALERT_TYPES:
        raise ValueError(f"unknown alert type: {alert_type!r}")
    if dedup_hours <= 0:
        raise ValueError("dedup_hours must be positive")
    checked_at = now or datetime.now(UTC)
    dedup_key = f"{alert_type}:{entity or dataset or 'global'}"
    severity = ALERT_TYPES[alert_type]
    clean_message = sanitize_message(message)
    clean_details = sanitize_message(details) if details else None
    ensure_alerts_table(spark, ops)
    existing = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT alert_id, first_seen_at, last_seen_at,
                   occurrence_count
            FROM {ops}.ops.alerts
            WHERE dedup_key = '{_sql_literal(dedup_key)}' AND status = 'OPEN'"""
    ).collect()
    for row in existing:
        last_seen = row["last_seen_at"]
        if last_seen is not None and isinstance(last_seen, datetime):
            # Spark collect() returns naive datetimes; a naive
            # last_seen compared against aware ``checked_at`` raises
            # TypeError and the second alert for the same dedup key
            # crashes. A naive value is UTC.
            last_seen_dt = (
                last_seen
                if last_seen.tzinfo is not None
                else last_seen.replace(tzinfo=UTC)
            )
        else:
            last_seen_dt = None
        if last_seen_dt is not None and (
            checked_at - last_seen_dt
        ) < timedelta(hours=dedup_hours):
            alert_id = row["alert_id"]
            spark.sql(  # type: ignore[attr-defined]
                f"""UPDATE {ops}.ops.alerts
                    SET occurrence_count = occurrence_count + 1,
                        last_seen_at = TIMESTAMP
                          '{checked_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")}',
                        message = '{clean_message.replace("'", "''")}'
                    WHERE alert_id = '{_sql_literal(str(alert_id))}'"""
            )
            return {
                "alert_id": alert_id,
                "dedup_key": dedup_key,
                "alert_type": alert_type,
                "severity": severity,
                "occurrence_count": int(row["occurrence_count"]) + 1,
                "status": "OPEN",
                "deduplicated": True,
            }
    first_seen = checked_at
    alert_id = (
        f"alert:{dedup_key}:{first_seen.astimezone(UTC).strftime('%Y%m%dT%H%M')}"
    )
    row = {
        "alert_id": alert_id,
        "dedup_key": dedup_key,
        "alert_type": alert_type,
        "severity": severity,
        "dataset": dataset,
        "first_seen_at": first_seen,
        "last_seen_at": first_seen,
        "occurrence_count": 1,
        "status": "OPEN",
        "run_id": run_id,
        "source_check_id": source_check_id,
        "message": clean_message,
        "details": clean_details,
    }
    write_alert(spark, ops, row)
    return {**row, "deduplicated": False}


def set_alert_status(
    spark: Any, ops: str, alert_id: str, new_status: str
) -> None:
    """Transition one alert (OPEN -> ACKNOWLEDGED/RESOLVED).

    RESOLVED is terminal for the dedup window: a later occurrence of
    the same incident creates a new alert row. Raises ValueError on
    an unknown alert or an illegal transition.
    """
    if new_status not in ("OPEN", "ACKNOWLEDGED", "RESOLVED"):
        raise ValueError(f"unknown alert status: {new_status!r}")
    rows = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT status FROM {ops}.ops.alerts
            WHERE alert_id = '{_sql_literal(alert_id)}'"""
    ).collect()
    if not rows:
        raise ValueError(f"unknown alert_id: {alert_id!r}")
    old = rows[0]["status"]
    allowed = {
        "OPEN": {"ACKNOWLEDGED", "RESOLVED"},
        "ACKNOWLEDGED": {"RESOLVED", "OPEN"},
        "RESOLVED": set(),
    }
    if new_status not in allowed[old]:
        raise ValueError(
            f"illegal alert transition: {old!r} -> {new_status!r}"
        )
    spark.sql(  # type: ignore[attr-defined]
        f"""UPDATE {ops}.ops.alerts SET status = '{new_status}'
            WHERE alert_id = '{_sql_literal(alert_id)}'"""
    )


# ---------------------------------------------------------------------------
# Phase 6 Ops tables and writers (ADR-005 §6.9–6.12)
# ---------------------------------------------------------------------------


def ensure_alerts_table(spark: Any, catalog: str) -> None:
    """Create ``ops.alerts`` (ADR-005 §6.12 core columns plus the
    plan §4.5 suggested fields dataset/run_id/source_check_id/
    message/details)."""
    sql = spark.sql  # type: ignore[attr-defined]
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.alerts (
            alert_id STRING NOT NULL, dedup_key STRING NOT NULL,
            alert_type STRING NOT NULL, severity STRING NOT NULL,
            dataset STRING, first_seen_at TIMESTAMP NOT NULL,
            last_seen_at TIMESTAMP NOT NULL, occurrence_count BIGINT NOT NULL,
            status STRING NOT NULL, run_id STRING, source_check_id STRING,
            message STRING, details STRING
        ) USING DELTA"""
    )


def ensure_monitoring_tables(spark: Any, catalog: str) -> None:
    """Create the Phase 6-owned Ops tables if they do not exist.

    ``ops.freshness_results`` (§6.9), ``ops.integrity_results``
    (§6.10), ``ops.reconciliation_results`` (§6.11) and ``ops.alerts``
    (§6.12). The DDL follows the ADR contracts; the plan §4
    suggested extra fields (``last_ingested_at``,
    ``expected/observed_offsets``, ``details``, ``session_type``,
    ``unexpected_bar_ts``, alert ``dataset/run_id/source_check_id/
    message/details``) are added as nullable columns.
    """
    sql = spark.sql  # type: ignore[attr-defined]
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.freshness_results (
            check_id STRING NOT NULL, dataset STRING NOT NULL,
            checked_at TIMESTAMP NOT NULL, last_event_ts TIMESTAMP,
            last_ingested_at TIMESTAMP, lag_minutes DOUBLE,
            sla_minutes INT NOT NULL, status STRING NOT NULL
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.integrity_results (
            check_id STRING NOT NULL, dataset STRING NOT NULL,
            topic STRING, partition INT, expected_offsets BIGINT,
            observed_offsets BIGINT, missing_offsets BIGINT,
            duplicate_business_keys BIGINT, checked_at TIMESTAMP NOT NULL,
            status STRING NOT NULL, details STRING
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.reconciliation_results (
            recon_id STRING NOT NULL, symbol STRING NOT NULL,
            trading_date_sydney DATE NOT NULL, session_type STRING,
            expected_count INT NOT NULL, actual_distinct_count INT NOT NULL,
            missing_bar_ts ARRAY<TIMESTAMP> NOT NULL,
            unexpected_bar_ts ARRAY<TIMESTAMP> NOT NULL,
            replay_run_id STRING, checked_at TIMESTAMP NOT NULL,
            status STRING NOT NULL
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.monitoring_metrics (
            metric_id STRING NOT NULL, metric_name STRING NOT NULL,
            metric_value DOUBLE, checked_at TIMESTAMP NOT NULL,
            run_id STRING, details STRING
        ) USING DELTA"""
    )
    ensure_alerts_table(spark, catalog)


@with_delta_retry()
def write_alert(spark: Any, catalog: str, row: dict[str, Any]) -> None:
    """MERGE one alert row by alert_id (insert-only for new rows)."""
    from asx_index.schema import ALERT_SCHEMA

    df = spark.createDataFrame([row], schema=ALERT_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("alert_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.alerts AS t
            USING alert_batch AS s
            ON t.alert_id = s.alert_id
            WHEN NOT MATCHED THEN INSERT *"""
    )


@with_delta_retry()
def write_freshness_result(spark: Any, catalog: str, row: dict[str, Any]) -> None:
    """MERGE one freshness result by check_id (idempotent re-check)."""
    from asx_index.schema import FRESHNESS_RESULT_SCHEMA

    df = spark.createDataFrame([row], schema=FRESHNESS_RESULT_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("freshness_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.freshness_results AS t
            USING freshness_batch AS s
            ON t.check_id = s.check_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


@with_delta_retry()
def write_integrity_result(spark: Any, catalog: str, row: dict[str, Any]) -> None:
    """MERGE one integrity result by check_id (idempotent re-check)."""
    from asx_index.schema import INTEGRITY_RESULT_SCHEMA

    df = spark.createDataFrame([row], schema=INTEGRITY_RESULT_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("integrity_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.integrity_results AS t
            USING integrity_batch AS s
            ON t.check_id = s.check_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


@with_delta_retry()
def write_monitoring_metric(
    spark: Any, catalog: str, row: dict[str, Any]
) -> None:
    """MERGE one monitoring metric row by metric_id (idempotent).

    One row per (metric, check minute); a re-run in the same minute
    replaces instead of double-counting. Explicit
    ``MONITORING_METRIC_SCHEMA``: ``metric_value`` is usually None
    for percentile metrics with no sample yet.
    """
    from asx_index.schema import MONITORING_METRIC_SCHEMA

    df = spark.createDataFrame([row], schema=MONITORING_METRIC_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("monitoring_metric_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.monitoring_metrics AS t
            USING monitoring_metric_batch AS s
            ON t.metric_id = s.metric_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


@with_delta_retry()
def write_recon_result(spark: Any, catalog: str, row: dict[str, Any]) -> None:
    """MERGE one reconciliation result by recon_id.

    Each check attempt uses its own recon_id (symbol + trading date
    + check minute), so repeated attempts are separate rows, never
    an overwrite of the earlier attempt's outcome.
    """
    from asx_index.schema import RECON_RESULT_SCHEMA

    df = spark.createDataFrame([row], schema=RECON_RESULT_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("recon_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.reconciliation_results AS t
            USING recon_batch AS s
            ON t.recon_id = s.recon_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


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


@with_delta_retry()
def write_quarantine_rows(spark: Any, catalog: str, rows: list[dict]) -> None:
    """MERGE quarantine rows by quarantine_id.

    ``WHEN NOT MATCHED THEN INSERT`` only: a retry never overwrites the
    original raw payload or review history. Transient concurrent-write
    conflicts are retried (5 total attempts, Phase 5). Explicit
    ``QUARANTINE_SCHEMA`` (audit M1): ``reprocessed_at`` is always
    None on first write.
    """
    from asx_index.schema import QUARANTINE_SCHEMA

    if not rows:
        return
    df = spark.createDataFrame(rows, schema=QUARANTINE_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("quarantine_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.quarantine AS t
            USING quarantine_batch AS s
            ON t.quarantine_id = s.quarantine_id
            WHEN NOT MATCHED THEN INSERT *"""
    )


@with_delta_retry()
def write_dq_results(spark: Any, catalog: str, rows: list[dict]) -> None:
    """MERGE DQ metric rows by evaluation_id.

    A replay replaces the metrics for the same evaluation instead of
    double-counting (ADR-005 §6.6). Transient concurrent-write
    conflicts are retried (5 total attempts, Phase 5). Explicit
    ``DQ_RESULTS_SCHEMA`` (audit M1): ``run_id`` is usually None.
    """
    from asx_index.schema import DQ_RESULTS_SCHEMA

    if not rows:
        return
    df = spark.createDataFrame(rows, schema=DQ_RESULTS_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("dq_results_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.dq_results AS t
            USING dq_results_batch AS s
            ON t.evaluation_id = s.evaluation_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


@with_delta_retry()
def write_gate_result(spark: Any, catalog: str, decision: Any) -> None:
    """MERGE one gate decision into ``ops.dq_gate_results`` by gate_id.

    ``published_at`` is never set by this write (it is set by
    :func:`mark_gate_published` only after the target write succeeds),
    and a re-write never clobbers an already-set ``published_at``.
    The ADR gate table has no ``run_id`` column; run context lives in
    the caller's run record (Phase 5 ``ops.pipeline_runs``).
    Explicit ``GATE_RESULT_SCHEMA`` (audit M1): ``published_at`` is
    always None on this write.
    """
    from datetime import UTC, datetime

    from asx_index.schema import GATE_RESULT_SCHEMA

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
        ],
        schema=GATE_RESULT_SCHEMA,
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


@with_delta_retry()
def mark_gate_published(
    spark: Any, catalog: str, gate_id: str, published_at: datetime
) -> None:
    """Set ``published_at`` on a PASS gate row after the target write.

    Only a PASS row is marked; FAIL/ERROR rows never get a publication
    timestamp. The UPDATE is idempotent, so a transient conflict retry
    is safe.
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
