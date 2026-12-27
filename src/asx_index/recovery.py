"""Recovery orchestration: Historical Backfill, checkpoint recovery,
Delta restore and CDF / partial Gold-write recovery (Phase 5).

Pure planning/validation logic lives here (no Spark needed) and the
Spark execution functions take injectable collaborators, so the
orchestration — dry-run writes nothing, approval is mandatory, a run
lock blocks concurrency, a gate FAIL blocks publication, a CDF gap
never advances a cursor — is unit-testable locally. The thin CLI
entrypoints in ``ops/`` wire the real Spark implementations.

Invariants (phase-5 plan §3, ADR-001–005):

- A backfill reuses the Phase 3 parse / DQ / Silver ``MERGE`` and the
  Phase 4 version-bound Gold gate; it overrides **only** the
  automatic age routing, never validation, precedence or gates.
- A replay-mode record's new Kafka offset is not authoritative
  (audit M3); only an approved override for selected keys may
  supersede it, with full audit (operator, incident, source,
  before/after, stable replay id).
- Recovery never fabricates unavailable data, never silently skips
  an expired CDF range, never deletes/overwrites a checkpoint, and
  never manually advances a CDF cursor to hide an inconsistency.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime, time, timedelta
from typing import Any

from asx_index.dq import DataQualityError
from asx_index.errors import (
    CDF_GAP,
    CheckpointError,
    PipelineError,
    RestoreError,
    RunLockError,
    SourceCoverageError,
)
from asx_index.monitoring import session_close, session_kind
from asx_index.ops import ACTIVE_RUN_STATUSES
from asx_index.parse import SYDNEY_TZ

# ---------------------------------------------------------------------------
# Historical Backfill planning (plan §9)
# ---------------------------------------------------------------------------

BACKFILL_SOURCES = ("bronze", "kafka", "yahoo")
BACKFILL_SYMBOL = "^AXJO"

# Maximum backfill span. Yahoo 5-minute history is limited and a
# bounded interval is a safety property of the job; Bronze retention
# can be longer, but an operator needing more than 60 days should run
# two bounded intervals (each separately approved and audited).
MAX_BACKFILL_DAYS = 60


@dataclass(frozen=True)
class BackfillPlan:
    """A validated, dry-run-first Historical Backfill plan.

    ``execute`` is False by default: a plan alone performs no writes.
    Execution additionally requires ``--execute`` (explicit operator
    approval), an incident id and a free run lock.
    """

    source: str
    symbol: str
    start: datetime  # aware UTC, inclusive
    end: datetime  # aware UTC, exclusive
    incident_id: str
    operator: str | None = None
    work_item_id: str | None = None
    execute: bool = False
    dry_run: bool = True

    @property
    def replay_id(self) -> str:
        """Stable replay identity (audit trail, run lock, run record)."""
        return backfill_replay_id(self.source, self.symbol, self.start, self.end)


def backfill_replay_id(
    source: str, symbol: str, start: datetime, end: datetime
) -> str:
    """Deterministic replay id from source + symbol + UTC interval."""
    stamp = lambda ts: ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"replay:{source}:{symbol}:{stamp(start)}:{stamp(end)}"


def build_backfill_plan(
    *,
    source: str,
    symbol: str,
    start: datetime,
    end: datetime,
    incident_id: str | None,
    operator: str | None = None,
    work_item_id: str | None = None,
    execute: bool = False,
) -> BackfillPlan:
    """Validate backfill inputs and return a plan.

    Raises ValueError on: unknown source, wrong symbol, naive or
    unordered interval, span over ``MAX_BACKFILL_DAYS``, or an
    execution request without an incident id. A dry-run plan needs no
    incident id; execution does.
    """
    if source not in BACKFILL_SOURCES:
        raise ValueError(
            f"unknown backfill source: {source!r} "
            f"(expected one of {BACKFILL_SOURCES})"
        )
    if symbol != BACKFILL_SYMBOL:
        raise ValueError(
            f"backfill symbol must be {BACKFILL_SYMBOL!r}, got {symbol!r}"
        )
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("backfill start/end must be timezone-aware (UTC)")
    start = start.astimezone(UTC)
    end = end.astimezone(UTC)
    if start >= end:
        raise ValueError("backfill start must be earlier than backfill end")
    if end - start > timedelta(days=MAX_BACKFILL_DAYS):
        raise ValueError(
            f"backfill span exceeds {MAX_BACKFILL_DAYS} days; run bounded "
            "intervals instead (each separately approved)"
        )
    if execute and not incident_id:
        raise ValueError(
            "backfill --execute requires --incident-id (explicit approval)"
        )
    return BackfillPlan(
        source=source,
        symbol=symbol,
        start=start,
        end=end,
        incident_id=incident_id or "",
        operator=operator,
        work_item_id=work_item_id,
        execute=execute,
        dry_run=not execute,
    )


def check_run_lock(existing_runs: list[dict], run_id: str) -> None:
    """Raise :class:`RunLockError` when an active run holds the lock.

    ``existing_runs`` are ``ops.pipeline_runs`` rows (``run_id`` +
    ``status``) for the same run id. A completed/failed run does not
    hold the lock — re-execution after completion is allowed and must
    be idempotent.
    """
    for row in existing_runs:
        if row.get("run_id") != run_id:
            continue
        if row.get("status") in ACTIVE_RUN_STATUSES:
            raise RunLockError(run_id, str(row.get("status")))


# ---------------------------------------------------------------------------
# Source coverage (plan §9.2–9.3)
# ---------------------------------------------------------------------------

SESSION_START = time(10, 0)
SESSION_END = time(16, 0)
BAR_MINUTES = 5


def expected_session_slots(start: datetime, end: datetime) -> list[datetime]:
    """5-minute bar starts inside Sydney session hours, weekdays only.

    Slots are 10:00–15:55 ``Australia/Sydney`` on weekdays; the
    post-close grace is a fetch window, not a bar slot. Holidays and
    shortened sessions simply have no bars — a missing slot is a gap
    to report, never a bar to fabricate.
    """
    start = start.astimezone(UTC)
    end = end.astimezone(UTC)
    slots: list[datetime] = []
    day = start.astimezone(SYDNEY_TZ).date()
    last_day = end.astimezone(SYDNEY_TZ).date()
    while day <= last_day:
        if session_kind(day) not in ("closed", "unverified"):
            slot = datetime.combine(day, SESSION_START, tzinfo=SYDNEY_TZ)
            close = datetime.combine(day, session_close(day), tzinfo=SYDNEY_TZ)
            while slot < close:
                slot_utc = slot.astimezone(UTC)
                if start <= slot_utc < end:
                    slots.append(slot_utc)
                slot += timedelta(minutes=BAR_MINUTES)
        day += timedelta(days=1)
    return slots


@dataclass(frozen=True)
class CoverageResult:
    """Outcome of a source-coverage check for one backfill interval."""

    present_count: int
    expected_count: int
    missing_slots: tuple[datetime, ...]
    available_min: datetime | None
    available_max: datetime | None
    out_of_range: bool

    @property
    def ok(self) -> bool:
        """Coverage is sufficient to execute: at least one source row
        in the interval and the interval lies inside the source's
        available range. Interior missing slots are gaps to record
        (holidays / shortened sessions), not a refusal — the plan
        lists them and the run record keeps them for Phase 6
        reconciliation. Nothing is fabricated to fill them.
        """
        return self.present_count > 0 and not self.out_of_range


def check_source_coverage(
    *,
    start: datetime,
    end: datetime,
    present_bar_ts: list[datetime],
    available_min: datetime | None,
    available_max: datetime | None,
) -> CoverageResult:
    """Check a source covers the backfill interval.

    ``present_bar_ts`` are the distinct bar starts the source holds
    in [start, end). ``available_min``/``available_max`` bound the
    source's retained history (None when unknown — then only the
    present-count check applies).
    """
    present = sorted(
        ts.astimezone(UTC) for ts in present_bar_ts if start <= ts.astimezone(UTC) < end
    )
    expected = expected_session_slots(start, end)
    present_set = set(present)
    missing = tuple(slot for slot in expected if slot not in present_set)
    out_of_range = False
    if available_min is not None and start < available_min.astimezone(UTC):
        out_of_range = True
    if available_max is not None and end > available_max.astimezone(UTC):
        out_of_range = True
    return CoverageResult(
        present_count=len(present),
        expected_count=len(expected),
        missing_slots=missing,
        available_min=available_min,
        available_max=available_max,
        out_of_range=out_of_range,
    )


@dataclass
class SourceRead:
    """One source read for a backfill interval (Spark or test fake)."""

    batch: Any  # Kafka-shaped DataFrame for merge_silver
    present_bar_ts: list[datetime] = field(default_factory=list)
    available_min: datetime | None = None
    available_max: datetime | None = None


# ---------------------------------------------------------------------------
# Backfill execution orchestration (plan §9.3)
# ---------------------------------------------------------------------------

GOLD_CONSUMERS = ("gold_fact", "gold_daily", "gold_ma")


def preview_backfill_conflicts(
    candidates: list[Any],
    accepted_by_key: dict[tuple[str, datetime], Any],
) -> dict[str, Any]:
    """Conflict preview for a backfill batch (plan §9.2 step 3).

    Pure: runs the same ``apply_silver_batch`` resolution the merge
    would run and lists the keys where the batch would CHANGE an
    already-accepted Silver row, with before/after values. Also
    reports the keys that would be inserts, no-ops, stale, or
    conflicts — the operator sees the full impact before approving.
    """
    from asx_index.tables import apply_silver_batch

    outcome = apply_silver_batch(candidates, accepted_by_key)

    def _values(candidate: Any) -> dict[str, Any]:
        return {
            "open": candidate.open,
            "high": candidate.high,
            "low": candidate.low,
            "close": candidate.close,
            "volume": candidate.volume,
            "offset": candidate.offset,
            "topic": candidate.topic,
            "override_replay_id": candidate.override_replay_id,
        }

    would_change: list[dict[str, Any]] = []
    for candidate in outcome.updates:
        accepted = accepted_by_key[candidate.key]
        would_change.append(
            {
                "symbol": candidate.symbol,
                "bar_ts": candidate.bar_ts.isoformat(),
                "resolution": "update",
                "before": _values(accepted),
                "after": _values(candidate),
            }
        )
    return {
        "would_change": would_change,
        "would_change_count": len(would_change),
        "insert_count": len(outcome.inserts),
        "noop_count": len(outcome.noops),
        "stale_count": len(outcome.stale),
        "conflict_count": len(outcome.conflicts),
        "conflicts": [
            {
                "symbol": conflict.key[0],
                "bar_ts": conflict.key[1].isoformat(),
                "reason": conflict.reason,
            }
            for conflict in outcome.conflicts
        ],
    }


def _override_summary(preview: dict[str, Any] | None) -> str:
    """Compact before/after summary of a preview for the run record.

    Only the changes that would actually land in Silver are listed
    (first 10, then a count). The full preview stays in the returned
    result dict; this string is what the ``ops.pipeline_runs`` row
    records, so an approved Yahoo override's before/after values are
    auditable after the fact.
    """
    if not preview:
        return ""
    changes = preview.get("would_change") or []
    if not changes:
        return "overrides: none (no accepted row would change)"
    parts = []
    for entry in changes[:10]:
        before = entry["before"]
        after = entry["after"]
        parts.append(
            f"{entry['symbol']}|{entry['bar_ts']}: "
            f"close {before['close']}->{after['close']} "
            f"(offset {before['offset']}->{after['offset']}, "
            f"source {after['topic']})"
        )
    suffix = (
        f" (+{len(changes) - 10} more)"
        if len(changes) > 10
        else ""
    )
    return "overrides: " + "; ".join(parts) + suffix


def execute_backfill(
    plan: BackfillPlan,
    *,
    catalog: str,
    read_source: Any,
    merge_silver_fn: Any,
    apply_gold_fn: Any,
    write_run_fn: Any,
    existing_runs: list[dict],
    update_work_item_fn: Any | None = None,
    preview_fn: Any | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Execute an approved backfill plan (or dry-run it).

    ``read_source(plan)`` returns a :class:`SourceRead`;
    ``merge_silver_fn(batch, catalog, run_id, approved_override=True)``
    returns the Silver summary; ``apply_gold_fn(consumer)`` returns a
    Gold summary with ``gate_status``; ``write_run_fn(row_dict)``
    writes an ``ops.pipeline_runs`` row; ``existing_runs`` are the
    current run rows for the lock check. Dry-run performs no writes
    at all (no run row, no Silver/Gold write, no work-item update).

    ``preview_fn(read)`` is optional: when given it returns the
    conflict preview for the batch (keys that would change an
    already-accepted Silver row, with before/after values) and the
    preview is included in the result and — on execution — its
    before/after summary is recorded in the SUCCEEDED run row, so
    an approved Yahoo override is auditable after the fact. Without
    it the result carries ``conflict_preview: None``.

    On success the run is SUCCEEDED and, when ``plan.work_item_id``
    is set, the work item is COMPLETED. On any failure the run is
    FAILED (written through a best-effort writer that never masks
    the original exception) and the exception is re-raised.
    """
    started = now or datetime.now(UTC)
    if plan.dry_run:
        read = read_source(plan)
        coverage = check_source_coverage(
            start=plan.start,
            end=plan.end,
            present_bar_ts=read.present_bar_ts,
            available_min=read.available_min,
            available_max=read.available_max,
        )
        preview = preview_fn(read) if preview_fn is not None else None
        return {
            "replay_id": plan.replay_id,
            "mode": "dry_run",
            "source": plan.source,
            "interval": (plan.start, plan.end),
            "present_count": coverage.present_count,
            "expected_count": coverage.expected_count,
            "missing_slots": [s.isoformat() for s in coverage.missing_slots],
            "coverage_ok": coverage.ok,
            "out_of_range": coverage.out_of_range,
            "conflict_preview": preview,
            "writes": [],
        }
    # --- execution: approval, lock, coverage, write, verify ---------
    check_run_lock(existing_runs, plan.replay_id)
    run_row: dict[str, Any] = {
        "pipeline": "asx_index",
        "task": "historical_backfill",
        "status": "STARTED",
        "started_at": started,
        "run_id": plan.replay_id,
        "attempt": 1,
        "details": (
            f"source={plan.source} incident={plan.incident_id} "
            f"operator={plan.operator or 'unknown'}"
        ),
    }
    write_run_fn(dict(run_row))
    try:
        read = read_source(plan)
        coverage = check_source_coverage(
            start=plan.start,
            end=plan.end,
            present_bar_ts=read.present_bar_ts,
            available_min=read.available_min,
            available_max=read.available_max,
        )
        if not coverage.ok:
            raise SourceCoverageError(
                f"source {plan.source!r} does not cover "
                f"{plan.start.isoformat()}..{plan.end.isoformat()}: "
                f"present={coverage.present_count} "
                f"out_of_range={coverage.out_of_range}",
                details={
                    "replay_id": plan.replay_id,
                    "missing_slots": len(coverage.missing_slots),
                },
            )
        # Conflict preview (plan §9.2 step 3): computed from the same
        # batch before any write, so the run record can carry the
        # before/after values of every accepted row this backfill
        # would change. Read-only; a missing preview_fn means no
        # preview (unit tests without a Spark session).
        preview = preview_fn(read) if preview_fn is not None else None
        silver = merge_silver_fn(
            read.batch,
            catalog,
            run_id=plan.replay_id,
            approved_override=True,
        )
        gold: dict[str, Any] = {}
        for consumer in GOLD_CONSUMERS:
            summary = apply_gold_fn(consumer)
            gold[consumer] = summary
            if summary.get("gate_status") not in ("PASS", None):
                # apply_gold_* raises on FAIL/ERROR via the gate, but
                # a summary that reports otherwise is still a failure.
                raise DataQualityError(
                    f"gold gate {summary.get('gate_status')} for "
                    f"{consumer} during backfill {plan.replay_id}"
                )
        missing = [s.isoformat() for s in coverage.missing_slots]
        result = {
            "replay_id": plan.replay_id,
            "mode": "execute",
            "source": plan.source,
            "interval": (plan.start, plan.end),
            "present_count": coverage.present_count,
            "expected_count": coverage.expected_count,
            "missing_slots": missing,
            "coverage_ok": True,
            "conflict_preview": preview,
            "silver": silver,
            "gold": gold,
            "writes": ["silver", "gold_fact", "gold_daily", "gold_ma"],
        }
        write_run_fn(
            dict(
                run_row,
                status="SUCCEEDED",
                ended_at=datetime.now(UTC),
                rows_in=coverage.present_count,
                rows_out=silver.get("inserts", 0) + silver.get("updates", 0),
                rows_rejected=silver.get("quarantine", 0),
                details=(
                    f"source={plan.source} incident={plan.incident_id} "
                    f"missing_slots={len(missing)} "
                    f"{_override_summary(preview)}"
                ),
            )
        )
        if plan.work_item_id and update_work_item_fn is not None:
            update_work_item_fn(
                plan.work_item_id,
                "COMPLETED",
                replay_run_id=plan.replay_id,
                completed_at=datetime.now(UTC),
            )
        return result
    except Exception as exc:
        from asx_index.errors import classify_exception, sanitize_message

        try:
            write_run_fn(
                dict(
                    run_row,
                    status="FAILED",
                    ended_at=datetime.now(UTC),
                    error_code=classify_exception(exc),
                    error_message=sanitize_message(str(exc)),
                )
            )
        except Exception as write_exc:  # noqa: BLE001 - logging must not mask
            print(
                "WARNING: pipeline_runs FAILED row could not be written "
                f"(original error preserved): "
                f"{sanitize_message(str(write_exc))}",
                file=sys.stderr,
            )
        if plan.work_item_id and update_work_item_fn is not None:
            try:
                update_work_item_fn(
                    plan.work_item_id,
                    "FAILED",
                    replay_run_id=plan.replay_id,
                    error_details=sanitize_message(str(exc))[:500],
                )
            except Exception as item_exc:  # noqa: BLE001 - never mask
                print(
                    "WARNING: work item could not be marked FAILED "
                    f"(original error preserved): "
                    f"{sanitize_message(str(item_exc))}",
                    file=sys.stderr,
                )
        raise


# ---------------------------------------------------------------------------
# Controlled checkpoint recovery (plan §10)
# ---------------------------------------------------------------------------

CHECKPOINT_STREAMS = ("bronze", "silver")


@dataclass(frozen=True)
class CheckpointRecoveryPlan:
    """A validated checkpoint-recovery plan.

    The tool inspects and records the plan; the rebuilt stream itself
    is started by the owning notebook/job with ``new_path`` and
    ``boundary_value`` — the tool never starts a stream and never
    deletes or overwrites a checkpoint.
    """

    stream: str
    old_path: str
    new_path: str
    start: datetime
    end: datetime
    incident_id: str
    boundary: str  # "kafka_offsets" (bronze) | "delta_version" (silver)
    boundary_value: str
    steps: tuple[str, ...] = ()


def validate_checkpoint_recovery(
    *,
    stream: str,
    old_path: str,
    new_path: str,
    start: datetime,
    end: datetime,
    incident_id: str,
    boundary_value: str,
    new_path_exists: bool,
    coverage_ok: bool,
    approved: bool,
    execute: bool,
) -> CheckpointRecoveryPlan:
    """Validate a checkpoint-recovery request (pure).

    Raises :class:`CheckpointError` on: unknown stream, empty paths,
    ``new_path == old_path``, an already-existing new path (the
    rebuild must use an isolated path), an unordered interval, missing
    source coverage, or an execution request without approval. A
    dry-run plan needs no approval.
    """
    if stream not in CHECKPOINT_STREAMS:
        raise CheckpointError(
            f"unknown checkpoint stream: {stream!r} "
            f"(expected one of {CHECKPOINT_STREAMS})"
        )
    if not old_path or not new_path:
        raise CheckpointError("old and new checkpoint paths are required")
    if new_path.rstrip("/") == old_path.rstrip("/"):
        raise CheckpointError(
            "new checkpoint path must differ from the old path: "
            "never rebuild in place, the original is kept for "
            "investigation"
        )
    if new_path_exists:
        raise CheckpointError(
            f"new checkpoint path already exists: {new_path!r}; choose "
            "an isolated path that does not exist yet"
        )
    if start.tzinfo is None or end.tzinfo is None:
        raise CheckpointError("start/end must be timezone-aware (UTC)")
    if start >= end:
        raise CheckpointError("recovery start must be earlier than end")
    if not coverage_ok:
        raise CheckpointError(
            "source does not cover the recovery interval; verify "
            "Kafka/Bronze retention before rebuilding"
        )
    if execute and not approved:
        raise CheckpointError(
            "checkpoint recovery --execute requires explicit approval "
            "(--approve) and an incident id"
        )
    if execute and not incident_id:
        raise CheckpointError(
            "checkpoint recovery --execute requires --incident-id"
        )
    boundary = "kafka_offsets" if stream == "bronze" else "delta_version"
    if not boundary_value:
        raise CheckpointError(
            f"a starting boundary is required ({boundary}): Kafka "
            "topic-partition offsets for Bronze, a Bronze Delta version "
            "for Silver"
        )
    return CheckpointRecoveryPlan(
        stream=stream,
        old_path=old_path,
        new_path=new_path,
        start=start.astimezone(UTC),
        end=end.astimezone(UTC),
        incident_id=incident_id,
        boundary=boundary,
        boundary_value=boundary_value,
        steps=(
            "stop affected jobs and prevent concurrent writers",
            f"preserve old checkpoint at {old_path}",
            f"rebuild stream {stream} with new checkpoint {new_path}",
            f"start from {boundary}={boundary_value}",
            "re-run shared Silver MERGE and historical routing",
            (
                "validate Silver/Gold uniqueness, work items, daily/MA "
                "and CDF cursor consistency before cutover"
            ),
        ),
    )


# ---------------------------------------------------------------------------
# Reviewed Delta restore (plan §11)
# ---------------------------------------------------------------------------

#: Tables a restore may target. Restoring anything else (e.g. an Ops
#: table) is refused — Ops history is audit evidence, not business
#: data to roll back.
ALLOWED_RESTORE_TABLES = frozenset(
    {
        "bronze.kafka_asx_index",
        "silver.asx_index_5m",
        "gold.fact_asx_index_5m",
        "gold.agg_daily_asx_index",
        "gold.agg_asx_index_5m_ma",
        "gold.dim_index",
        "gold.dim_date",
    }
)


@dataclass(frozen=True)
class RestorePlan:
    """A validated, reviewed Delta restore plan.

    ``rollback_version`` is the pre-restore current version: restoring
    back to it undoes this restore (rollback-of-rollback). The restore
    itself is a new Delta commit; ``reconciliation`` lists the
    downstream work required afterwards (a Silver restore is picked
    up by Gold CDF consumers automatically; a Gold restore needs the
    affected consumer re-derived via backfill; a Bronze restore is
    visible to the Silver stream as a new commit).
    """

    table: str
    target_version: int
    current_version: int
    commits_undone: int
    affected_consumers: tuple[str, ...]
    rollback_version: int
    reconciliation: tuple[str, ...]
    incident_id: str


def plan_restore(
    *,
    table: str,
    target_version: int,
    history_versions: list[int],
    consumer_cursors: dict[str, int | None],
    incident_id: str,
) -> RestorePlan:
    """Validate a restore request against Delta history (pure).

    Raises :class:`RestoreError` on: a table outside the allowed
    list, a target version not present in history, or a target that
    is not older than the current version (restoring to the current
    version is a no-op and is refused as a mistake).
    """
    if table not in ALLOWED_RESTORE_TABLES:
        raise RestoreError(
            f"restore refused for table {table!r}: only medallion "
            f"tables may be restored, never Ops tables"
        )
    if not history_versions:
        raise RestoreError(f"no Delta history available for {table!r}")
    current = max(history_versions)
    if target_version not in history_versions:
        raise RestoreError(
            f"target version {target_version} is not in the retained "
            f"history of {table!r} (available: "
            f"{min(history_versions)}..{current})"
        )
    if target_version >= current:
        raise RestoreError(
            f"target version {target_version} is not older than the "
            f"current version {current} of {table!r}; restoring to the "
            "current version is a no-op"
        )
    undone = sum(1 for v in history_versions if v > target_version)
    if table.startswith("silver."):
        affected = tuple(
            name
            for name, cursor in consumer_cursors.items()
            if cursor is not None and cursor >= target_version
        ) or ("gold_fact", "gold_daily", "gold_ma")
        reconciliation = (
            (
                "Silver restore is a new Delta commit: Gold CDF consumers "
                "pick it up on their next run (prepare -> gate -> publish "
                "per consumer); verify each consumer's gate and cursor "
                "afterwards."
            ),
            (
                "Re-validate Silver uniqueness and correction precedence "
                "after the restore."
            ),
        )
    elif table.startswith("gold."):
        consumer = {
            "gold.fact_asx_index_5m": "gold_fact",
            "gold.agg_daily_asx_index": "gold_daily",
            "gold.agg_asx_index_5m_ma": "gold_ma",
        }.get(table, "gold_fact")
        affected = (consumer,)
        reconciliation = (
            (
                f"Gold restore does not move the {consumer} CDF cursor: "
                "re-derive the affected range with the backfill tool "
                "(same interval, approved) so the restored table and "
                "Silver agree again, and verify the gate before publish."
            ),
        )
    else:  # bronze
        affected = ("silver_events",)
        reconciliation = (
            (
                "Bronze restore is a new Delta commit: the Silver stream "
                "sees it as new Bronze rows on its next micro-batch; "
                "verify no duplicate business keys land in Silver."
            ),
        )
    return RestorePlan(
        table=table,
        target_version=target_version,
        current_version=current,
        commits_undone=undone,
        affected_consumers=affected,
        rollback_version=current,
        reconciliation=reconciliation,
        incident_id=incident_id,
    )


def validate_restore_execution(
    plan: RestorePlan, *, approved: bool, writers_paused: bool
) -> None:
    """Approval guard for a restore execution (pure).

    Raises :class:`RestoreError` unless the operator approved this
    exact table/version and confirmed the writers are paused. A
    dry-run plan needs neither.
    """
    if not approved:
        raise RestoreError(
            f"restore of {plan.table} to version {plan.target_version} "
            "requires explicit approval (--approve)"
        )
    if not writers_paused:
        raise RestoreError(
            "restore requires the affected writers to be paused first "
            "(--writers-paused)"
        )


# ---------------------------------------------------------------------------
# CDF and partial Gold-write recovery (plan §8.4, EH6)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CdfRange:
    """An uncommitted CDF range for one Gold consumer."""

    start: int  # first version to consume (0 = bootstrap snapshot)
    end: int  # current Silver version

    @property
    def empty(self) -> bool:
        return self.start > self.end


def validate_cdf_range(
    cursor: int | None,
    current: int,
    earliest_available: int | None,
) -> CdfRange:
    """Validate the uncommitted CDF range for one consumer (pure).

    Raises :class:`PipelineError` with ``CDF_GAP`` when the required
    versions have expired (``cursor + 1 < earliest_available``) — the
    gap must be surfaced and planned as an approved snapshot/rebuild,
    never silently skipped by jumping the cursor to latest. A missing
    cursor (None) is the bootstrap: the full Silver snapshot.
    """
    if cursor is None:
        return CdfRange(start=0, end=current)
    if cursor >= current:
        return CdfRange(start=cursor + 1, end=current)
    if earliest_available is not None and cursor + 1 < earliest_available:
        raise PipelineError(
            CDF_GAP,
            f"CDF gap: consumer cursor is {cursor} but the earliest "
            f"available Silver version is {earliest_available}; "
            f"versions {cursor + 1}..{earliest_available - 1} expired. "
            "Stop and plan an approved snapshot/rebuild — never jump "
            "the cursor to latest.",
            details={
                "cursor": cursor,
                "current": current,
                "earliest_available": earliest_available,
            },
        )
    return CdfRange(start=cursor + 1, end=current)


def _earliest_silver_version(spark: Any, catalog: str) -> int | None:
    """Earliest retained Silver Delta version (CDF availability bound).

    Returns None when history is unavailable. CDF availability
    follows Delta log retention, so the earliest retained version
    bounds the earliest readable CDF version.
    """
    rows = spark.sql(  # type: ignore[attr-defined]
        f"DESCRIBE HISTORY {catalog}.silver.asx_index_5m"
    ).collect()
    versions = [int(r["version"]) for r in rows]
    return min(versions) if versions else None


def recover_gold_consumer(
    spark: Any,
    catalog: str,
    consumer: str,
    *,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Re-run one Gold consumer over its uncommitted CDF range.

    This is the recovery path for a partial Gold write (fact written,
    daily/MA/cursor failed) and for a crash between the target write
    and the cursor update: re-reading the same bounded range and
    re-running the consumer's idempotent, gated apply is safe — the
    MERGE is keyed on the business key and the gate is bound to the
    exact version range. A DQ gate FAIL/ERROR blocks the write and
    the cursor advance (raised by the apply path); a CDF gap raises
    before any write. Other consumers are untouched and may advance
    independently.
    """
    from asx_index.tables import (
        apply_gold_daily,
        apply_gold_fact,
        apply_gold_ma,
        get_cdf_cursor,
        silver_current_version,
    )

    applies = {
        "gold_fact": apply_gold_fact,
        "gold_daily": apply_gold_daily,
        "gold_ma": apply_gold_ma,
    }
    if consumer not in applies:
        raise ValueError(f"unknown Gold consumer: {consumer!r}")
    cursor = get_cdf_cursor(spark, consumer, catalog)
    current = silver_current_version(spark, catalog)
    earliest = _earliest_silver_version(spark, catalog)
    cdf_range = validate_cdf_range(cursor, current, earliest)
    if cdf_range.empty:
        return {
            "consumer": consumer,
            "mode": "up_to_date",
            "version": current,
            "cursor_after": cursor,
            "recovered": False,
        }
    summary = applies[consumer](spark, catalog, run_id=run_id)
    summary["recovered"] = True
    summary["range"] = [cdf_range.start, cdf_range.end]
    summary["cursor_after"] = get_cdf_cursor(spark, consumer, catalog)
    return summary


# ---------------------------------------------------------------------------
# Backfill source readers (Spark; plan §9.2–9.3)
# ---------------------------------------------------------------------------


def read_bronze_source(
    spark: Any, catalog: str, start: datetime, end: datetime
) -> SourceRead:
    """Read Bronze rows whose bar_ts is in [start, end).

    Bronze stores raw Kafka records, so the batch has exactly the
    Kafka shape ``merge_silver`` expects (key/value/topic/partition/
    offset/timestamp) — the original Kafka offsets are preserved, so
    ADR-001 Last Arrival Wins applies unchanged. ``bar_ts`` is read
    from the JSON value; rows whose value has no parseable bar_ts are
    still returned (``merge_silver`` quarantines them) but are not
    counted as present coverage.
    """
    start_s = start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    end_s = end.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    bar_expr = (
        "CAST(get_json_object(CAST(value AS STRING), '$.bar_ts') "
        "AS TIMESTAMP)"
    )
    batch = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT key, value, topic, partition, offset, timestamp
            FROM {catalog}.bronze.kafka_asx_index
            WHERE {bar_expr} >= TIMESTAMP '{start_s}'
              AND {bar_expr} < TIMESTAMP '{end_s}'"""
    )
    present = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT DISTINCT {bar_expr} AS bar_ts
            FROM {catalog}.bronze.kafka_asx_index
            WHERE {bar_expr} >= TIMESTAMP '{start_s}'
              AND {bar_expr} < TIMESTAMP '{end_s}'"""
    ).collect()
    bounds = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT MIN({bar_expr}) AS lo, MAX({bar_expr}) AS hi
            FROM {catalog}.bronze.kafka_asx_index"""
    ).collect()
    lo = bounds[0]["lo"] if bounds else None
    hi = bounds[0]["hi"] if bounds else None
    return SourceRead(
        batch=batch,
        present_bar_ts=[r["bar_ts"] for r in present if r["bar_ts"] is not None],
        available_min=lo,
        available_max=hi,
    )


def kafka_source_options(
    bootstrap: str,
    topic: str,
    *,
    username: str | None = None,
    password: str | None = None,
    ca_location: str | None = None,
) -> dict[str, str]:
    """Batch Kafka read options, mirroring the Bronze notebook.

    SASL credentials come from the caller (secret scope / env), never
    from a file. The password is used only inside the JAAS config
    string and is never printed or logged. Databricks shades the
    Kafka client, so the JAAS login module uses the ``kafkashaded``
    class name.
    """
    options: dict[str, str] = {
        "kafka.bootstrap.servers": bootstrap,
        "subscribe": topic,
        "startingOffsets": "earliest",
        "endingOffsets": "latest",
        "failOnDataLoss": "false",
    }
    if username:
        options["kafka.security.protocol"] = "SASL_SSL"
        options["kafka.sasl.mechanism"] = "PLAIN"
        options["kafka.sasl.jaas.config"] = (
            "kafkashaded.org.apache.kafka.common.security.plain."
            "PlainLoginModule required "
            f'username="{username}" password="{password or ""}";'
        )
        if ca_location:
            options["kafka.ssl.truststore.type"] = "PEM"
            options["kafka.ssl.truststore.location"] = ca_location
    return options


def read_kafka_source(
    spark: Any,
    topic: str,
    bootstrap: str,
    start: datetime,
    end: datetime,
    *,
    username: str | None = None,
    password: str | None = None,
    ca_location: str | None = None,
) -> SourceRead:
    """Read the retained Kafka range, filtered to [start, end) by bar_ts.

    A bounded batch read cannot address offsets by timestamp through
    Spark SQL alone, so the retained range (earliest → latest) is
    read and filtered by the bar_ts inside the JSON value — the dev
    topic is small (3-day Aiven retention). ``available_min`` /
    ``available_max`` are the retained range's bar bounds, so an
    interval outside retention fails the coverage check instead of
    silently returning nothing.
    """
    start_s = start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    end_s = end.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    options = kafka_source_options(
        bootstrap,
        topic,
        username=username,
        password=password,
        ca_location=ca_location,
    )
    raw = spark.read.format("kafka").options(**options).load()  # type: ignore[attr-defined]
    bar_expr = (
        "CAST(get_json_object(CAST(value AS STRING), '$.bar_ts') "
        "AS TIMESTAMP)"
    )
    batch = raw.selectExpr(
        "key", "value", "topic", "partition", "offset", "timestamp"
    ).filter(f"{bar_expr} >= TIMESTAMP '{start_s}'")
    batch = batch.filter(f"{bar_expr} < TIMESTAMP '{end_s}'")
    present = raw.selectExpr(
        f"{bar_expr} AS bar_ts"
    ).filter(f"{bar_expr} IS NOT NULL").collect()
    stamps = [r["bar_ts"] for r in present if r["bar_ts"] is not None]
    in_range = [ts for ts in stamps if start <= ts.astimezone(UTC) < end]
    return SourceRead(
        batch=batch,
        present_bar_ts=in_range,
        available_min=min(stamps) if stamps else None,
        available_max=max(stamps) if stamps else None,
    )


def read_yahoo_source(
    spark: Any,
    symbol: str,
    start: datetime,
    end: datetime,
    *,
    fetcher: Any | None = None,
    now: datetime | None = None,
) -> SourceRead:
    """Fetch Yahoo bars for [start, end) and shape them as a batch.

    Direct Yahoo backfill has no Kafka offset: the batch uses
    topic ``"yahoo"``, partition 0 and offset ``-1`` (sentinel), and
    every value carries ``ingestion_mode: "replay"``. The batch is
    only ever consumed with an approved override, so the sentinel
    offset never gains authority — and a later normal Kafka record
    for the same key still wins by offset (partition 0, offset > -1).
    ``fetcher`` replaces the Yahoo downloader (tests); ``now`` is the
    fetch time used for the still-forming-bar cutoff (defaults to the
    actual current time, so all historical bars are complete).
    """
    # Deferred import: the producer module imports pandas at module
    # level, and recovery.py must stay importable without it (the
    # Yahoo source is only one of three backfill sources).
    from ingestion.intraday_index_ingest import (
        fetch_bars as _fetch_bars,
    )
    from ingestion.intraday_index_ingest import (
        normalize_bars as _normalize_bars,
    )
    from ingestion.intraday_index_ingest import (
        serialize_bar as _serialize_bar,
    )

    fetch_time = now or datetime.now(UTC)
    frame = _fetch_bars(
        symbol, "5m", start=start, end=end, period=None, downloader=fetcher
    )
    normalized = _normalize_bars(frame, symbol, fetch_time)
    rows = []
    for bar in normalized.bars:
        key, value = _serialize_bar(bar, ingestion_mode="replay")
        rows.append(
            (
                key.encode("utf-8"),
                value,
                "yahoo",
                0,
                -1,
                fetch_time,
            )
        )
    df = spark.createDataFrame(  # type: ignore[attr-defined]
        rows,
        schema=["key", "value", "topic", "partition", "offset", "timestamp"],
    )
    present = [bar.bar_ts for bar in normalized.bars]
    return SourceRead(
        batch=df,
        present_bar_ts=present,
        available_min=min(present) if present else None,
        available_max=max(present) if present else None,
    )
