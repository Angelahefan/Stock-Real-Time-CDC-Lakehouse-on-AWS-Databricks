"""Publish Gold daily aggregates as a native Iceberg mirror.

Databricks stays the single writer of Gold (Delta). This module is the
pure, testable core of the daily publisher described in
docs/iceberg-multi-engine.md: it gates on EOD reconciliation, reads the
most recent trading days from Gold, overwrites those trading_date
partitions in the Iceberg mirror (idempotent), then reconciles the
mirror back against Gold before reporting success.

All I/O goes through injected ports so unit tests and the local
sandbox run without Databricks, S3, Glue or Snowflake:

- ``source``: reads reconciliation status and Gold rows.
- ``mirror``: writes/reads the Iceberg table.
- ``run_log``: records the publish attempt (ops.iceberg_publish_runs).

Production wiring lives in ops/publish_iceberg_mirror.py.
"""

from __future__ import annotations

import math
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any, Protocol

GOLD_DAILY_TABLE = "gold.agg_daily_asx_index"
MIRROR_NAMESPACE = "asx_gold"
MIRROR_TABLE = "agg_daily_asx_index"
DEFAULT_WINDOW_DAYS = 5

# Column order is the published contract; keep in sync with
# src/asx_index/tables.py gold.agg_daily_asx_index DDL.
GOLD_DAILY_COLUMNS = (
    "symbol",
    "trading_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "volume_data_complete",
    "bar_count",
)

# Reconciliation statuses that allow publishing. GAP/ERROR block;
# NOT_APPLICABLE (holiday/weekend) means there is nothing new to
# publish for that date, which also blocks a scheduled publish.
PUBLISHABLE_RECON_STATUSES = frozenset({"OK", "BACKFILLED"})


class PublishBlocked(RuntimeError):
    """Raised when the reconciliation gate refuses publishing."""


class PublishReconcileError(RuntimeError):
    """Raised when the mirror does not match Gold after writing."""


@dataclass(frozen=True)
class GoldDailyRow:
    symbol: str
    trading_date: date
    open: float
    high: float
    low: float
    close: float
    volume: int | None
    volume_data_complete: bool
    bar_count: int

    def validate(self) -> None:
        if not self.symbol:
            raise ValueError("symbol must not be empty")
        for name in ("open", "high", "low", "close"):
            value = getattr(self, name)
            if value is None or not math.isfinite(value):
                raise ValueError(f"{name} must be a finite number: {value!r}")
        if self.high < self.low:
            raise ValueError(
                f"high {self.high} < low {self.low} on {self.trading_date}"
            )
        if self.bar_count <= 0:
            raise ValueError(f"bar_count must be positive: {self.bar_count}")
        if self.volume is not None and self.volume < 0:
            raise ValueError(f"volume must not be negative: {self.volume}")


def row_from_mapping(raw: dict[str, Any]) -> GoldDailyRow:
    """Build a row from a SQL API / dict record, coercing types."""
    trading_date = raw["trading_date"]
    if isinstance(trading_date, str):
        trading_date = date.fromisoformat(trading_date[:10])
    volume = raw.get("volume")
    complete = raw["volume_data_complete"]
    if isinstance(complete, str):
        complete = complete.strip().lower() in {"true", "1", "t"}
    row = GoldDailyRow(
        symbol=str(raw["symbol"]),
        trading_date=trading_date,
        open=float(raw["open"]),
        high=float(raw["high"]),
        low=float(raw["low"]),
        close=float(raw["close"]),
        volume=None if volume is None else int(volume),
        volume_data_complete=bool(complete),
        bar_count=int(raw["bar_count"]),
    )
    row.validate()
    return row


@dataclass(frozen=True)
class PublishWindow:
    """Trading dates to (re)publish, oldest first."""

    dates: tuple[date, ...]

    @property
    def start(self) -> date:
        return self.dates[0]

    @property
    def end(self) -> date:
        return self.dates[-1]


def select_window(
    available_dates: list[date],
    *,
    window_days: int = DEFAULT_WINDOW_DAYS,
    start: date | None = None,
    end: date | None = None,
) -> PublishWindow:
    """Pick the publish window from Gold trading dates.

    Scheduled runs republish the most recent ``window_days`` trading
    dates so late Gold corrections overwrite the mirror. Manual runs
    may pass an explicit start/end range instead.
    """
    if window_days <= 0:
        raise ValueError("window_days must be positive")
    unique = sorted(set(available_dates))
    if not unique:
        raise PublishBlocked("Gold has no trading dates to publish")
    if start is not None or end is not None:
        if start is not None and end is not None and start > end:
            raise ValueError(f"start {start} is after end {end}")
        chosen = [
            d
            for d in unique
            if (start is None or d >= start) and (end is None or d <= end)
        ]
        if not chosen:
            raise PublishBlocked(
                f"no Gold trading dates in range {start}..{end}"
            )
        return PublishWindow(tuple(chosen))
    return PublishWindow(tuple(unique[-window_days:]))


def check_recon_gate(statuses: dict[date, str], window: PublishWindow) -> None:
    """Refuse to publish unless the latest window date reconciled OK.

    Only the newest date in the window is gated: older dates were
    gated when they were newest, and republishing them is exactly how
    late corrections propagate. A missing status blocks too — no
    evidence of reconciliation is not reconciliation.
    """
    latest = window.end
    status = statuses.get(latest)
    if status is None:
        raise PublishBlocked(
            f"no reconciliation result for {latest}; refusing to publish"
        )
    if status not in PUBLISHABLE_RECON_STATUSES:
        raise PublishBlocked(
            f"reconciliation status for {latest} is {status}; "
            "refusing to publish"
        )


@dataclass(frozen=True)
class TableSummary:
    row_count: int
    close_sum: float
    max_trading_date: date | None


def summarize(rows: list[GoldDailyRow]) -> TableSummary:
    return TableSummary(
        row_count=len(rows),
        close_sum=round(sum(r.close for r in rows), 6),
        max_trading_date=max((r.trading_date for r in rows), default=None),
    )


def reconcile(
    gold_rows: list[GoldDailyRow], mirror_rows: list[GoldDailyRow]
) -> TableSummary:
    """Exact-match check of the published window, row by row."""
    gold = {(r.symbol, r.trading_date): r for r in gold_rows}
    mirror = {(r.symbol, r.trading_date): r for r in mirror_rows}
    if len(gold) != len(gold_rows):
        raise PublishReconcileError("duplicate (symbol, trading_date) in Gold")
    if gold.keys() != mirror.keys():
        missing = sorted(gold.keys() - mirror.keys())
        extra = sorted(mirror.keys() - gold.keys())
        raise PublishReconcileError(
            f"mirror keys differ from Gold; missing={missing} extra={extra}"
        )
    for key, expected in gold.items():
        actual = mirror[key]
        if actual != expected:
            raise PublishReconcileError(
                f"mirror row differs from Gold for {key}: "
                f"gold={expected} mirror={actual}"
            )
    return summarize(gold_rows)


class GoldSource(Protocol):
    def recon_statuses(self, dates: list[date]) -> dict[date, str]: ...

    def gold_dates(self) -> list[date]: ...

    def gold_rows(self, window: PublishWindow) -> list[GoldDailyRow]: ...


class IcebergMirror(Protocol):
    def overwrite_window(
        self, window: PublishWindow, rows: list[GoldDailyRow]
    ) -> int | None:
        """Replace the window partitions; return new snapshot id."""
        ...

    def read_window(self, window: PublishWindow) -> list[GoldDailyRow]: ...


class RunLog(Protocol):
    def record(self, record: dict[str, Any]) -> None: ...


@dataclass
class PublishResult:
    run_id: str
    window: PublishWindow
    rows_published: int
    snapshot_id: int | None
    summary: TableSummary
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None


def publish(
    source: GoldSource,
    mirror: IcebergMirror,
    *,
    window_days: int = DEFAULT_WINDOW_DAYS,
    start: date | None = None,
    end: date | None = None,
    run_log: RunLog | None = None,
    run_id: str | None = None,
    now: datetime | None = None,
) -> PublishResult:
    """Run one publish: gate -> read -> overwrite -> reconcile -> log.

    The run log is written for blocked/failed attempts too, then the
    original exception propagates so the scheduler sees the failure.
    """
    run_id = run_id or uuid.uuid4().hex
    started = now or datetime.now(UTC)
    record: dict[str, Any] = {
        "run_id": run_id,
        "started_at": started,
        "status": "STARTED",
        "window_start": None,
        "window_end": None,
        "rows_published": None,
        "snapshot_id": None,
        "error_message": None,
    }
    try:
        window = select_window(
            source.gold_dates(),
            window_days=window_days,
            start=start,
            end=end,
        )
        record["window_start"] = window.start
        record["window_end"] = window.end
        check_recon_gate(source.recon_statuses(list(window.dates)), window)
        rows = source.gold_rows(window)
        if not rows:
            raise PublishBlocked(f"Gold returned no rows for {window}")
        for row in rows:
            row.validate()
            if row.trading_date not in window.dates:
                raise PublishReconcileError(
                    f"Gold row outside publish window: {row.trading_date}"
                )
        snapshot_id = mirror.overwrite_window(window, rows)
        summary = reconcile(rows, mirror.read_window(window))
    except Exception as exc:
        record["status"] = (
            "BLOCKED" if isinstance(exc, PublishBlocked) else "FAILED"
        )
        record["error_message"] = str(exc)[:1000]
        record["finished_at"] = datetime.now(UTC)
        if run_log is not None:
            run_log.record(record)
        raise
    finished = datetime.now(UTC)
    record.update(
        status="SUCCEEDED",
        rows_published=len(rows),
        snapshot_id=snapshot_id,
        finished_at=finished,
    )
    if run_log is not None:
        run_log.record(record)
    return PublishResult(
        run_id=run_id,
        window=window,
        rows_published=len(rows),
        snapshot_id=snapshot_id,
        summary=summary,
        started_at=started,
        finished_at=finished,
    )
