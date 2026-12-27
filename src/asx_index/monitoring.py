"""Monitoring, integrity and reconciliation logic (Phase 6).

Pure functions only — no Spark, no I/O. The ``ops/`` entrypoints read
live tables and call these, and ``asx_index.ops`` persists the results.

Design rules (plan §7, ADR-001/002/005):
- Lateness classification is Phase 3's canonical ``classify_arrival``;
  nothing here recalculates a different lateness policy. Monitoring
  only *aggregates* the classification Phase 3 already produced.
- Valid late data is operational lateness, never a DQ failure.
- A bar is never fabricated: a missing expected slot is a GAP to
  report, never a row to synthesize.
- The ASX calendar below is verified against the official ASX trading
  calendar (asx.com.au, 2026 and 2027). It covers 2026–2027 only;
  later years need the calendar extended and re-verified before strict
  EOD checks run (flagged for Angela). Unknown short sessions are
  treated conservatively: a date with no verified session shape is
  NOT_APPLICABLE, never a false GAP.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

SYDNEY_TZ = ZoneInfo("Australia/Sydney")
SESSION_START = time(10, 0)
SESSION_END = time(16, 0)
EARLY_CLOSE_END = time(14, 10)
BAR_MINUTES = 5
FULL_SESSION_SLOTS = 72  # 10:00–15:55 on a normal full day
EARLY_CLOSE_SLOTS = 50  # 10:00–14:05 when trading ceases at 14:10

# ASX full-day closures, verified against the official ASX trading
# calendar (https://www.asx.com.au/markets/market-resources/
# trading-hours-calendar/cash-market-trading-hours/trading-calendar).
# ANZAC Day 2026-04-25 falls on a Saturday, so it is not a weekday
# closure; Boxing Day 2026-12-26 falls on a Saturday and is observed
# on Monday 2026-12-28. In 2027 ANZAC Day falls on a Sunday
# (2027-04-25) and the substitute Monday 2027-04-26 is a TRADING day
# (ASX does not observe it); Christmas Day 2027-12-25 (Saturday) is
# observed Monday 2027-12-27 and Boxing Day 2027-12-26 (Sunday) is
# observed Tuesday 2027-12-28 — both closed.
ASX_HOLIDAYS: dict[int, dict[date, str]] = {
    2026: {
        date(2026, 1, 1): "New Year's Day",
        date(2026, 1, 26): "Australia Day",
        date(2026, 4, 3): "Good Friday",
        date(2026, 4, 6): "Easter Monday",
        date(2026, 6, 8): "King's Birthday",
        date(2026, 12, 25): "Christmas Day",
        date(2026, 12, 28): "Boxing Day (observed)",
    },
    2027: {
        date(2027, 1, 1): "New Year's Day",
        date(2027, 1, 26): "Australia Day",
        date(2027, 3, 26): "Good Friday",
        date(2027, 3, 29): "Easter Monday",
        date(2027, 6, 14): "King's Birthday",
        date(2027, 12, 25): "Christmas Day",
        date(2027, 12, 27): "Christmas Day (observed)",
        date(2027, 12, 28): "Boxing Day (observed)",
    },
}

# ASX shortened sessions: normal trading ceases at 14:10 Sydney time.
# Last bar start is 14:05, giving 50 slots (10:00–14:05).
ASX_EARLY_CLOSE: dict[int, dict[date, str]] = {
    2026: {
        date(2026, 12, 24): "Last business day before Christmas Day",
        date(2026, 12, 31): "Last business day of the year",
    },
    2027: {
        date(2027, 12, 24): "Last business day before Christmas Day",
        date(2027, 12, 31): "Last business day of the year",
    },
}

#: Latest year covered by the verified calendar above. Dates beyond
#: this year are treated as unverified (NOT_APPLICABLE for strict
#: checks) until the calendar is extended.
CALENDAR_COVERAGE_END_YEAR = 2027


def as_utc_aware(ts: datetime | None) -> datetime | None:
    """Normalize a timestamp read from Spark to aware UTC.

    PySpark ``collect()`` returns NAIVE datetimes (the JVM timestamp
    has no zone), while this module assumes aware datetimes
    everywhere. A naive value is therefore UTC, not an error — attach
    UTC instead of crashing on a naive/aware comparison. An aware
    value is converted to UTC so set membership against the UTC
    expected slots works regardless of the source zone.
    """
    if ts is None:
        return None
    if ts.tzinfo is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def session_kind(day: date) -> str:
    """``"full"`` | ``"early_close"`` | ``"closed"`` for a Sydney date.

    Weekends and verified holidays are closed. A date outside the
    verified calendar years is also ``"closed"`` for strict-check
    purposes only when it is a weekend/holiday; a weekday beyond the
    calendar is reported as ``"unverified"`` so callers can choose
    NOT_APPLICABLE instead of guessing.
    """
    if day.weekday() >= 5:
        return "closed"
    year_holidays = ASX_HOLIDAYS.get(day.year, {})
    if day in year_holidays:
        return "closed"
    if day in ASX_EARLY_CLOSE.get(day.year, {}):
        return "early_close"
    if day.year > CALENDAR_COVERAGE_END_YEAR:
        return "unverified"
    return "full"


def session_close(day: date) -> time:
    """Sydney close time for a session day (16:00, or 14:10 early)."""
    return EARLY_CLOSE_END if session_kind(day) == "early_close" else SESSION_END


def expected_session_slots(day: date) -> list[datetime]:
    """Expected 5-minute bar starts (UTC) for one Sydney trading date.

    Full day: 10:00–15:55 Sydney (72 slots). Early close: 10:00–14:05
    Sydney (50 slots). Closed/unverified days: no slots — a missing
    slot is a gap to report, never a bar to fabricate.
    """
    kind = session_kind(day)
    if kind in ("closed", "unverified"):
        return []
    close = session_close(day)
    slot = datetime.combine(day, SESSION_START, tzinfo=SYDNEY_TZ)
    close_dt = datetime.combine(day, close, tzinfo=SYDNEY_TZ)
    slots: list[datetime] = []
    while slot < close_dt:
        slots.append(slot.astimezone(UTC))
        slot += timedelta(minutes=BAR_MINUTES)
    return slots


def optional_closing_slots(day: date) -> list[datetime]:
    """Optional closing-auction bar starts (UTC) for one Sydney date.

    Yahoo publishes two bars after continuous trading ends: at the
    close (16:00 Sydney, covering 16:00-16:05) and close+5 (16:05,
    covering the closing auction to ~16:10). They are real data but
    not guaranteed, so EOD reconciliation allowlists them: present
    is fine, absent is not a gap. Early-close days shift with
    ``session_close`` (14:10/14:15). Closed/unverified: none.

    Early-close days additionally allowlist every 5-minute slot from
    the early close through the normal close+5 (16:05): Yahoo still
    published a stray 15:45 bar on 2026-12-24 (actual 53 vs expected
    50), which failed EOD reconciliation on 24/25 Dec. Those bars are
    tolerated if already ingested, never expected; the producer now
    filters them out at source (see ingestion session guard).
    """
    kind = session_kind(day)
    if kind in ("closed", "unverified"):
        return []
    close_dt = datetime.combine(day, session_close(day), tzinfo=SYDNEY_TZ)
    if kind == "early_close":
        normal_close = datetime.combine(day, SESSION_END, tzinfo=SYDNEY_TZ)
        slots, slot = [], close_dt
        while slot <= normal_close + timedelta(minutes=BAR_MINUTES):
            slots.append(slot.astimezone(UTC))
            slot += timedelta(minutes=BAR_MINUTES)
        return slots
    return [
        close_dt.astimezone(UTC),
        (close_dt + timedelta(minutes=BAR_MINUTES)).astimezone(UTC),
    ]


def session_state(now: datetime) -> str:
    """``"before_open"`` | ``"in_session"`` | ``"after_close"`` |
    ``"non_trading_day"`` for an aware timestamp.

    DST-safe: all comparisons happen in Australia/Sydney.
    """
    local = now.astimezone(SYDNEY_TZ)
    day = local.date()
    kind = session_kind(day)
    if kind in ("closed", "unverified"):
        return "non_trading_day"
    start = datetime.combine(day, SESSION_START, tzinfo=SYDNEY_TZ)
    end = datetime.combine(day, session_close(day), tzinfo=SYDNEY_TZ)
    if local < start:
        return "before_open"
    if local >= end:
        return "after_close"
    return "in_session"


def most_recent_completed_session(now: datetime) -> date:
    """Sydney date of the most recently completed trading session.

    After close (16:00, or 14:10 early close) it is today; before
    that it is the previous trading day. Weekends/holidays are
    skipped backwards. Used as the default EOD reconciliation date.
    """
    local = now.astimezone(SYDNEY_TZ)
    day = local.date()
    state = session_state(now)
    if state != "after_close":
        day -= timedelta(days=1)
    while session_kind(day) in ("closed", "unverified"):
        day -= timedelta(days=1)
    return day


# ---------------------------------------------------------------------------
# Freshness SLAs (config/data_slas.json)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FreshnessSla:
    """Planned freshness targets (not observed values)."""

    dataset_sla_minutes: dict[str, int]
    source_grace_minutes: int = 5
    # Minutes after the open before a dataset is first judged.
    # Hourly Gold cannot contain today's bars until its 11:00 run
    # (the 10:00 run precedes Yahoo's first publishable bar), so
    # judging it at 10:35 against yesterday's close false-alarms
    # every morning (observed 2026-12-15: lag 1090m, STALE).
    dataset_first_evaluation_minutes: dict[str, int] = field(
        default_factory=dict
    )


def load_slas(path: str | Path) -> FreshnessSla:
    """Load and validate config/data_slas.json.

    Raises ValueError on missing keys, non-integer or non-positive
    targets. The SLA targets are independent of the 30-minute
    late-arrival classification in config/asx_index.json.
    """
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    freshness = raw.get("freshness")
    if not isinstance(freshness, dict) or not freshness:
        raise ValueError("data_slas.json must contain a 'freshness' object")
    sla: dict[str, int] = {}
    first_evaluation: dict[str, int] = {}
    for dataset, spec in freshness.items():
        if not isinstance(spec, dict) or "sla_minutes" not in spec:
            raise ValueError(f"data_slas.json: {dataset!r} needs sla_minutes")
        minutes = spec["sla_minutes"]
        if not isinstance(minutes, int) or isinstance(minutes, bool) or minutes <= 0:
            raise ValueError(
                f"data_slas.json: {dataset!r} sla_minutes must be a "
                f"positive integer, got {minutes!r}"
            )
        sla[dataset] = minutes
        delay = spec.get("first_evaluation_minutes_after_open", 0)
        if not isinstance(delay, int) or isinstance(delay, bool) or delay < 0:
            raise ValueError(
                f"data_slas.json: {dataset!r} "
                "first_evaluation_minutes_after_open must be >= 0"
            )
        if delay:
            first_evaluation[dataset] = delay
    grace = raw.get("source_grace_minutes", 5)
    if not isinstance(grace, int) or isinstance(grace, bool) or grace < 0:
        raise ValueError("data_slas.json: source_grace_minutes must be >= 0")
    return FreshnessSla(
        dataset_sla_minutes=sla,
        source_grace_minutes=grace,
        dataset_first_evaluation_minutes=first_evaluation,
    )


# ---------------------------------------------------------------------------
# Freshness evaluation (M3)
# ---------------------------------------------------------------------------

FRESH = "FRESH"
STALE = "STALE"
NO_DATA = "NO_DATA"
NOT_APPLICABLE = "NOT_APPLICABLE"
FRESHNESS_ERROR = "ERROR"


@dataclass(frozen=True)
class FreshnessOutcome:
    """Result of one freshness evaluation (pure, testable)."""

    dataset: str
    status: str  # FRESH | STALE | NO_DATA | NOT_APPLICABLE | ERROR
    checked_at: datetime
    last_event_ts: datetime | None
    last_ingested_at: datetime | None
    lag_minutes: float | None  # event-time lag; None when no data
    ingestion_lag_minutes: float | None  # processing-time lag
    sla_minutes: int
    session_state: str
    details: str = ""
    bar_due: bool = False  # True once a bar should have arrived today


def _floor_5min(ts: datetime) -> datetime:
    """Floor an aware timestamp to the previous 5-minute boundary."""
    return ts.replace(minute=(ts.minute // BAR_MINUTES) * BAR_MINUTES, second=0, microsecond=0)


def evaluate_freshness(
    *,
    dataset: str,
    last_event_ts: datetime | None,
    last_ingested_at: datetime | None,
    now: datetime,
    sla_minutes: int,
    source_grace_minutes: int = 5,
    first_evaluation_minutes_after_open: int = 0,
) -> FreshnessOutcome:
    """Evaluate freshness for one dataset at ``now`` (aware UTC).

    - Outside the session (before open, after close, non-trading
      day): NOT_APPLICABLE, never stale.
    - In session with no event at all: NO_DATA (not a fake zero lag).
    - In session: the latest bar that should have arrived is the
      5-minute bar start at or before ``now - 5min - grace`` (the bar
      completes 5 minutes after it starts, then the provider has the
      grace period to publish it); lag is measured against it. A lag
      within the SLA is FRESH; beyond it is STALE.
      Before the first bar of the day is due, an event from a prior
      session is not stale (nothing is overdue yet).
    - Event time and ingestion time are tracked separately: lag is
      event-time currency; ingestion lag is reported alongside it so
      source delay and pipeline backlog are distinguishable.
    """
    # Spark collect() returns naive datetimes; normalize at the
    # boundary so a naive read never crashes the aware arithmetic.
    last_event_ts = as_utc_aware(last_event_ts)
    last_ingested_at = as_utc_aware(last_ingested_at)
    now = as_utc_aware(now)
    assert now is not None
    state = session_state(now)
    ingestion_lag = None
    if last_ingested_at is not None:
        ingestion_lag = max(0.0, (now - last_ingested_at).total_seconds() / 60.0)
    if state != "in_session":
        return FreshnessOutcome(
            dataset=dataset,
            status=NOT_APPLICABLE,
            checked_at=now,
            last_event_ts=last_event_ts,
            last_ingested_at=last_ingested_at,
            lag_minutes=None,
            ingestion_lag_minutes=ingestion_lag,
            sla_minutes=sla_minutes,
            session_state=state,
            details=f"outside applicable session ({state})",
        )
    if first_evaluation_minutes_after_open:
        local_now = now.astimezone(SYDNEY_TZ)
        session_start = datetime.combine(
            local_now.date(), SESSION_START, tzinfo=SYDNEY_TZ
        )
        first_evaluation = session_start + timedelta(
            minutes=first_evaluation_minutes_after_open
        )
        if now < first_evaluation:
            # Publish-cadence-aware: an hourly dataset has had no
            # chance to publish today's bars yet, so yesterday's
            # close is not stale. Judging resumes at
            # first_evaluation, so a genuinely broken first publish
            # still alarms then.
            return FreshnessOutcome(
                dataset=dataset,
                status=NOT_APPLICABLE,
                checked_at=now,
                last_event_ts=last_event_ts,
                last_ingested_at=last_ingested_at,
                lag_minutes=None,
                ingestion_lag_minutes=ingestion_lag,
                sla_minutes=sla_minutes,
                session_state=state,
                details=(
                    "before first evaluation window "
                    f"({first_evaluation.isoformat()})"
                ),
            )
    if last_event_ts is None:
        local_now = now.astimezone(SYDNEY_TZ)
        day = local_now.date()
        session_start = datetime.combine(day, SESSION_START, tzinfo=SYDNEY_TZ)
        due = _floor_5min(
            now - timedelta(minutes=BAR_MINUTES + source_grace_minutes)
        )
        return FreshnessOutcome(
            dataset=dataset,
            status=NO_DATA,
            checked_at=now,
            last_event_ts=None,
            last_ingested_at=last_ingested_at,
            lag_minutes=None,
            ingestion_lag_minutes=ingestion_lag,
            sla_minutes=sla_minutes,
            session_state=state,
            details="no event observed in session yet",
            bar_due=due >= session_start,
        )
    local_now = now.astimezone(SYDNEY_TZ)
    day = local_now.date()
    session_start = datetime.combine(day, SESSION_START, tzinfo=SYDNEY_TZ)
    # Latest bar start that should have arrived: a bar starting at T
    # completes at T+5 and the provider then has `source_grace_minutes`
    # to publish it, so it is due at T+5+grace. The bar itself is
    # still forming (or inside its publication grace) before that.
    due = _floor_5min(
        now - timedelta(minutes=BAR_MINUTES + source_grace_minutes)
    )
    if due < session_start:
        # No bar is due yet today; a prior-session event is not stale.
        return FreshnessOutcome(
            dataset=dataset,
            status=FRESH,
            checked_at=now,
            last_event_ts=last_event_ts,
            last_ingested_at=last_ingested_at,
            lag_minutes=0.0,
            ingestion_lag_minutes=ingestion_lag,
            sla_minutes=sla_minutes,
            session_state=state,
            details="no bar due yet in this session",
        )
    lag = max(0.0, (due - last_event_ts).total_seconds() / 60.0)
    status = FRESH if lag <= sla_minutes else STALE
    return FreshnessOutcome(
        dataset=dataset,
        status=status,
        checked_at=now,
        last_event_ts=last_event_ts,
        last_ingested_at=last_ingested_at,
        lag_minutes=lag,
        ingestion_lag_minutes=ingestion_lag,
        sla_minutes=sla_minutes,
        session_state=state,
        details=(
            f"latest completed bar due {due.isoformat()}, "
            f"last event {last_event_ts.isoformat()}, lag {lag:.1f}m "
            f"vs SLA {sla_minutes}m"
        ),
        bar_due=True,
    )


# ---------------------------------------------------------------------------
# Integrity checks (M4)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OffsetCheck:
    """Per-(topic, partition) offset continuity result."""

    topic: str
    partition: int
    expected_min: int
    expected_max: int
    observed_count: int
    missing_offsets: tuple[int, ...] = ()
    ambiguous_missing: tuple[int, ...] = ()
    duplicate_offsets: tuple[int, ...] = ()
    status: str = "PASS"  # PASS | FAIL | NOT_APPLICABLE | ERROR
    details: str = ""


def check_offsets(
    *,
    topic: str,
    partition: int,
    observed_offsets: list[int],
    retained_min: int | None = None,
) -> OffsetCheck:
    """Compare observed Bronze offsets against the contiguous range.

    The expected range is [min(observed), max(observed)]: Bronze is
    append-only raw Kafka, so every offset in that range should be
    present. Missing offsets *below* ``retained_min`` (the earliest
    retained Kafka offset) are retention-ambiguous, not certain loss —
    they are reported separately and do not fail the check on their
    own. Missing offsets inside the retained range are a confirmed
    gap. Duplicate offsets are reported separately.
    """
    if not observed_offsets:
        return OffsetCheck(
            topic=topic,
            partition=partition,
            expected_min=0,
            expected_max=-1,
            observed_count=0,
            status="NOT_APPLICABLE",
            details="no offsets observed in the checked range",
        )
    seen: dict[int, int] = {}
    for offset in observed_offsets:
        seen[offset] = seen.get(offset, 0) + 1
    duplicates = tuple(sorted(o for o, c in seen.items() if c > 1))
    lo, hi = min(seen), max(seen)
    missing = tuple(o for o in range(lo, hi + 1) if o not in seen)
    if retained_min is not None:
        ambiguous = tuple(o for o in missing if o < retained_min)
        confirmed = tuple(o for o in missing if o >= retained_min)
    else:
        ambiguous, confirmed = (), missing
    if confirmed:
        status = "FAIL"
        details = (
            f"{len(confirmed)} confirmed missing offset(s) in retained "
            f"range [{lo}, {hi}]"
        )
    elif duplicates:
        status = "FAIL"
        details = f"{len(duplicates)} duplicate offset(s) observed"
    else:
        status = "PASS"
        details = "offsets contiguous in retained range"
    if ambiguous:
        details += (
            f"; {len(ambiguous)} missing offset(s) below retention bound "
            f"{retained_min} (ambiguous, not certain loss)"
        )
    return OffsetCheck(
        topic=topic,
        partition=partition,
        expected_min=lo,
        expected_max=hi,
        observed_count=len(seen),
        missing_offsets=confirmed,
        ambiguous_missing=ambiguous,
        duplicate_offsets=duplicates,
        status=status,
        details=details,
    )


def check_unique_keys(keys: list[tuple]) -> tuple[int, list[tuple]]:
    """Count duplicate business keys. Returns (count, sorted keys)."""
    seen: dict[tuple, int] = {}
    for key in keys:
        seen[key] = seen.get(key, 0) + 1
    duplicates = sorted(k for k, c in seen.items() if c > 1)
    return len(duplicates), duplicates


@dataclass(frozen=True)
class CdfStall:
    """CDF consumer progress verdict for one consumer."""

    consumer: str
    status: str  # PASS | FAIL | NOT_APPLICABLE | ERROR
    cursor: int | None
    current_version: int
    details: str = ""


def detect_cdf_stall(
    *,
    consumer: str,
    cursor: int | None,
    current_version: int,
    last_progress_at: datetime | None,
    now: datetime,
    stall_minutes: int = 60,
) -> CdfStall:
    """Detect a stalled CDF consumer without false alarms.

    - Cursor ahead of the Silver version: ERROR (never silently
      up-to-date; a cursor must never be ahead).
    - No cursor yet: NOT_APPLICABLE (bootstrap, not a stall).
    - Cursor caught up: PASS even with no new input (normal no-input
      periods are not stalls).
    - Cursor behind with no progress for longer than the stall
      window: FAIL.
    """
    last_progress_at = as_utc_aware(last_progress_at)
    now = as_utc_aware(now)
    assert now is not None
    if cursor is not None and cursor > current_version:
        return CdfStall(
            consumer=consumer,
            status="ERROR",
            cursor=cursor,
            current_version=current_version,
            details=(
                f"cursor {cursor} ahead of Silver version "
                f"{current_version}; investigate before consuming"
            ),
        )
    if cursor is None:
        return CdfStall(
            consumer=consumer,
            status="NOT_APPLICABLE",
            cursor=None,
            current_version=current_version,
            details="consumer never initialized (bootstrap pending)",
        )
    if cursor >= current_version:
        return CdfStall(
            consumer=consumer,
            status="PASS",
            cursor=cursor,
            current_version=current_version,
            details="cursor caught up with Silver version",
        )
    if last_progress_at is None:
        return CdfStall(
            consumer=consumer,
            status="FAIL",
            cursor=cursor,
            current_version=current_version,
            details=(
                f"cursor {cursor} behind Silver version "
                f"{current_version} with no recorded progress time"
            ),
        )
    idle = (now - last_progress_at).total_seconds() / 60.0
    if idle > stall_minutes:
        return CdfStall(
            consumer=consumer,
            status="FAIL",
            cursor=cursor,
            current_version=current_version,
            details=(
                f"cursor {cursor} behind Silver version "
                f"{current_version}, no progress for {idle:.0f}m"
            ),
        )
    return CdfStall(
        consumer=consumer,
        status="PASS",
        cursor=cursor,
        current_version=current_version,
        details=f"cursor behind but progressing ({idle:.0f}m idle)",
    )


@dataclass(frozen=True)
class GoldCorrectionCheck:
    """Whether one accepted correction reached all Gold outputs."""

    bar_ts: datetime
    fact_ok: bool
    daily_ok: bool
    ma_ok: bool
    missing_ma: tuple[datetime, ...] = ()
    mismatched: tuple[str, ...] = ()

    @property
    def complete(self) -> bool:
        return self.fact_ok and self.daily_ok and self.ma_ok


def check_gold_correction_complete(
    *,
    bar_ts: datetime,
    expected_close: float,
    fact_row: dict[str, Any] | None,
    expected_daily: dict[str, Any] | None,
    daily_row: dict[str, Any] | None,
    expected_ma: list[tuple[datetime, float | None, float | None]],
    ma_rows: list[dict[str, Any]],
    tolerance: float = 1e-9,
) -> GoldCorrectionCheck:
    """Verify a corrected bar reached fact, daily and MA outputs.

    ``expected_ma`` lists (bar_ts, ma5, ma20) for the corrected bar
    plus up to 19 following observed bars (ADR-004). A missing MA row
    or a value outside tolerance fails that leg. Warm-up NULLs are
    expected values, not failures — ``expected_ma`` carries them.
    """
    # Spark collect() returns naive datetimes; normalize so the
    # comparisons below never mix naive and aware values.
    bar_ts = as_utc_aware(bar_ts)
    assert bar_ts is not None
    if fact_row is not None and fact_row.get("bar_ts") is not None:
        fact_row = {**fact_row, "bar_ts": as_utc_aware(fact_row["bar_ts"])}
    expected_ma = [
        (as_utc_aware(ts), ma5, ma20) for ts, ma5, ma20 in expected_ma
    ]
    ma_rows = [
        {**row, "bar_ts": as_utc_aware(row["bar_ts"])}
        if row.get("bar_ts") is not None
        else row
        for row in ma_rows
    ]
    mismatched: list[str] = []
    fact_ok = (
        fact_row is not None
        and fact_row.get("bar_ts") == bar_ts
        and fact_row.get("close") is not None
        and abs(float(fact_row["close"]) - expected_close) <= tolerance
    )
    if not fact_ok:
        mismatched.append("fact")
    daily_ok = True
    if expected_daily is not None:
        if daily_row is None:
            daily_ok = False
            mismatched.append("daily:missing")
        else:
            for key, expected in expected_daily.items():
                observed = daily_row.get(key)
                if expected is None or observed is None:
                    if expected is not observed:
                        daily_ok = False
                        mismatched.append(f"daily:{key}")
                elif isinstance(expected, float):
                    if abs(float(observed) - expected) > tolerance:
                        daily_ok = False
                        mismatched.append(f"daily:{key}")
                elif observed != expected:
                    daily_ok = False
                    mismatched.append(f"daily:{key}")
    observed_ma = {row["bar_ts"]: row for row in ma_rows}
    missing_ma: list[datetime] = []
    ma_ok = True
    for ts, exp_ma5, exp_ma20 in expected_ma:
        row = observed_ma.get(ts)
        if row is None:
            ma_ok = False
            missing_ma.append(ts)
            continue
        for key, expected in (("ma5", exp_ma5), ("ma20", exp_ma20)):
            observed = row.get(key)
            if expected is None or observed is None:
                if expected is not observed:
                    ma_ok = False
                    mismatched.append(f"ma:{ts.isoformat()}:{key}")
            elif abs(float(observed) - expected) > tolerance:
                ma_ok = False
                mismatched.append(f"ma:{ts.isoformat()}:{key}")
    return GoldCorrectionCheck(
        bar_ts=bar_ts,
        fact_ok=fact_ok,
        daily_ok=daily_ok,
        ma_ok=ma_ok,
        missing_ma=tuple(missing_ma),
        mismatched=tuple(mismatched),
    )


# ---------------------------------------------------------------------------
# Lateness / backlog metrics (M6)
# ---------------------------------------------------------------------------


def delay_percentiles(delays_minutes: list[float]) -> dict[str, float | int | None]:
    """Observed delay distribution (nearest-rank percentiles).

    Returns p50/p95/p99 only when the sample is non-empty; the sample
    count is always reported so a small sample is never mistaken for
    a stable distribution.
    """
    sample = sorted(delays_minutes)
    count = len(sample)
    if count == 0:
        return {"p50": None, "p95": None, "p99": None, "sample_count": 0}

    def _rank(p: float) -> float:
        index = max(0, math.ceil(p / 100.0 * count) - 1)
        return sample[index]

    return {
        "p50": _rank(50),
        "p95": _rank(95),
        "p99": _rank(99),
        "sample_count": count,
    }


@dataclass(frozen=True)
class ArrivalMetrics:
    """Arrival classification counts in distinct business keys.

    Counting unit is the distinct (symbol, bar_ts) key — retries and
    identical replays never inflate the counts.
    """

    normal_count: int
    late_auto_count: int
    historical_pending_count: int
    duplicate_noop_count: int
    correction_accepted_count: int
    correction_conflict_count: int
    delay_p50: float | None
    delay_p95: float | None
    delay_p99: float | None
    delay_sample_count: int


def aggregate_arrival_metrics(records: list[dict[str, Any]]) -> ArrivalMetrics:
    """Aggregate Phase 3 classification records (one per event).

    Each record carries ``category`` (normal/automatic_late/
    historical_pending, from ``classify_arrival``), ``business_key``,
    ``delay_minutes`` (apparent age, may be None), ``duplicate_noop``
    and ``correction``/``conflict`` flags. Deduplicated by business
    key: the first record per key wins for the category count, and
    the delay sample keeps one delay per key.
    """
    by_key: dict[tuple, dict[str, Any]] = {}
    for record in records:
        by_key.setdefault(record["business_key"], record)
    normal = late = historical = noop = accepted = conflict = 0
    delays: list[float] = []
    for record in by_key.values():
        category = record["category"]
        if category == "normal":
            normal += 1
        elif category == "automatic_late":
            late += 1
        elif category == "historical_pending":
            historical += 1
        if record.get("duplicate_noop"):
            noop += 1
        if record.get("correction_accepted"):
            accepted += 1
        if record.get("correction_conflict"):
            conflict += 1
        delay = record.get("delay_minutes")
        if delay is not None:
            delays.append(float(delay))
    percentiles = delay_percentiles(delays)
    return ArrivalMetrics(
        normal_count=normal,
        late_auto_count=late,
        historical_pending_count=historical,
        duplicate_noop_count=noop,
        correction_accepted_count=accepted,
        correction_conflict_count=conflict,
        delay_p50=percentiles["p50"],  # type: ignore[assignment]
        delay_p95=percentiles["p95"],  # type: ignore[assignment]
        delay_p99=percentiles["p99"],  # type: ignore[assignment]
        delay_sample_count=int(percentiles["sample_count"]),
    )


@dataclass(frozen=True)
class BacklogSummary:
    """Historical work-item backlog state."""

    open_count: int
    pending_count: int
    approved_count: int
    running_count: int
    failed_count: int
    completed_count: int
    unrecoverable_count: int
    oldest_pending_age_minutes: float | None
    oldest_pending_work_item_id: str | None


def backlog_summary(items: list[dict[str, Any]], now: datetime) -> BacklogSummary:
    """Summarize Phase 5 historical work items.

    Open = PENDING + APPROVED + RUNNING. Oldest pending age uses the
    oldest PENDING or APPROVED item (RUNNING items are already being
    worked). ``now`` must be timezone-aware.
    """
    now = as_utc_aware(now)
    assert now is not None
    by_status: dict[str, int] = {}
    oldest_age: float | None = None
    oldest_id: str | None = None
    for item in items:
        status = item["status"]
        by_status[status] = by_status.get(status, 0) + 1
        if status in ("PENDING", "APPROVED"):
            detected = as_utc_aware(item["detected_at"])
            if detected is None:
                continue
            age = (now - detected).total_seconds() / 60.0
            if oldest_age is None or age > oldest_age:
                oldest_age = age
                oldest_id = item["work_item_id"]
    return BacklogSummary(
        open_count=by_status.get("PENDING", 0)
        + by_status.get("APPROVED", 0)
        + by_status.get("RUNNING", 0),
        pending_count=by_status.get("PENDING", 0),
        approved_count=by_status.get("APPROVED", 0),
        running_count=by_status.get("RUNNING", 0),
        failed_count=by_status.get("FAILED", 0),
        completed_count=by_status.get("COMPLETED", 0),
        unrecoverable_count=by_status.get("UNRECOVERABLE", 0),
        oldest_pending_age_minutes=oldest_age,
        oldest_pending_work_item_id=oldest_id,
    )


# ---------------------------------------------------------------------------
# EOD reconciliation comparison (M5, pure)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReconComparison:
    """Expected-vs-actual slot comparison for one session."""

    expected_count: int
    actual_distinct_count: int
    missing: tuple[datetime, ...]
    unexpected: tuple[datetime, ...]
    status: str  # OK | GAP


def reconcile_session(
    expected_slots: list[datetime],
    actual_bar_ts: list[datetime],
    optional_slots: list[datetime] | None = None,
) -> ReconComparison:
    """Compare distinct Silver bar starts against expected slots.

    Missing slots are gaps to report; unexpected bars (in Silver for
    the session but not an expected slot) are also reported, except
    ``optional_slots`` (the closing-auction allowlist, see
    ``optional_closing_slots``): present is accepted, absent is not
    a gap. Neither is ever fabricated or silently dropped.
    """
    # Spark collect() returns naive datetimes; normalize both sides
    # so set membership never compares naive against aware.
    expected = {
        ts for ts in (as_utc_aware(t) for t in expected_slots) if ts is not None
    }
    actual = {
        ts for ts in (as_utc_aware(t) for t in actual_bar_ts) if ts is not None
    }
    optional = {
        ts
        for ts in (as_utc_aware(t) for t in (optional_slots or []))
        if ts is not None
    }
    missing = tuple(sorted(expected - actual))
    unexpected = tuple(sorted(actual - expected - optional))
    status = "OK" if not missing and not unexpected else "GAP"
    return ReconComparison(
        expected_count=len(expected),
        actual_distinct_count=len(actual),
        missing=missing,
        unexpected=unexpected,
        status=status,
    )


# ---------------------------------------------------------------------------
# Alert catalog (M6, plan §9)
# ---------------------------------------------------------------------------

ALERT_TYPES: dict[str, str] = {
    "PIPELINE_FAILED": "ERROR",
    "SILVER_STALE": "ERROR",
    "GOLD_STALE": "ERROR",
    "KAFKA_OFFSET_GAP": "ERROR",
    "DUPLICATE_BUSINESS_KEY": "CRITICAL",
    "CDF_PROGRESS_STALLED": "ERROR",
    "DQ_GATE_FAILED": "ERROR",
    "EOD_GAP": "ERROR",
    "HISTORICAL_BACKLOG_AGING": "WARNING",
    "HISTORICAL_BACKFILL_FAILED": "ERROR",
    "CORRECTION_CONFLICT": "WARNING",
    "GOLD_CORRECTION_INCOMPLETE": "ERROR",
    "SOURCE_HISTORY_UNAVAILABLE": "CRITICAL",
}

#: Initial dev threshold for backlog aging alerts (plan §7.2: propose
#: an initial dev value only; tune after observing real workloads).
DEFAULT_BACKLOG_AGE_THRESHOLD_MINUTES = 24 * 60

#: MA5/MA20 publication window (Phase 3: the gold_ma consumer is an
#: hourly CDF incremental batch, not a stream). A correction is only
#: expected in the MA table after the next hourly MA run, so the
#: correction-completeness check must not judge the MA leg before
#: this window has passed since the correction completed.
MA_PUBLICATION_WINDOW_MINUTES = 60

#: Alert notification dedup window (plan §4.5): 24 hours per alert
#: type/entity. Independent of the 24-hour late-data window.
ALERT_DEDUP_HOURS = 24


@dataclass(frozen=True)
class AlertEvent:
    """One alert evaluation outcome (before persistence/dedup)."""

    alert_type: str
    entity: str  # dataset / consumer / trading date / work item
    message: str
    severity: str = field(default="ERROR")

    def __post_init__(self) -> None:
        if self.alert_type not in ALERT_TYPES:
            raise ValueError(f"unknown alert type: {self.alert_type!r}")
        if self.severity not in ("INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ValueError(f"unknown severity: {self.severity!r}")

    @property
    def dedup_key(self) -> str:
        return f"{self.alert_type}:{self.entity}"


def evaluate_alerts(
    *,
    freshness: list[FreshnessOutcome] | None = None,
    integrity_failures: list[dict[str, Any]] | None = None,
    dq_gate_failures: list[dict[str, Any]] | None = None,
    eod_status: str | None = None,
    eod_trading_date: str | None = None,
    backlog: BacklogSummary | None = None,
    backlog_age_threshold_minutes: int = DEFAULT_BACKLOG_AGE_THRESHOLD_MINUTES,
    backfill_failures: list[dict[str, Any]] | None = None,
    correction_checks: list[GoldCorrectionCheck] | None = None,
    conflicts: list[dict[str, Any]] | None = None,
    source_unavailable: list[dict[str, Any]] | None = None,
    pipeline_failures: list[dict[str, Any]] | None = None,
) -> list[AlertEvent]:
    """Map check outcomes to alert events (pure, testable).

    No alert here executes anything: alerts only ever write an
    ``ops.alerts`` row. In particular, no alert auto-executes a
    Historical Backfill or bypasses operator approval.
    """
    events: list[AlertEvent] = []
    for failure in pipeline_failures or []:
        events.append(
            AlertEvent(
                alert_type="PIPELINE_FAILED",
                entity=str(failure.get("pipeline", "unknown")),
                message=str(
                    failure.get("details", "pipeline run failed")
                ),
                severity=ALERT_TYPES["PIPELINE_FAILED"],
            )
        )
    for outcome in freshness or []:
        if outcome.status == STALE:
            alert_type = (
                "SILVER_STALE"
                if "silver" in outcome.dataset
                else "GOLD_STALE"
            )
            events.append(
                AlertEvent(
                    alert_type=alert_type,
                    entity=outcome.dataset,
                    message=(
                        f"{outcome.dataset} stale: event lag "
                        f"{outcome.lag_minutes:.1f}m exceeds SLA "
                        f"{outcome.sla_minutes}m"
                    ),
                    severity=ALERT_TYPES[alert_type],
                )
            )
        elif outcome.status == NO_DATA:
            alert_type = (
                "SILVER_STALE"
                if "silver" in outcome.dataset
                else "GOLD_STALE"
            )
            events.append(
                AlertEvent(
                    alert_type=alert_type,
                    entity=outcome.dataset,
                    message=f"{outcome.dataset} has no data in session",
                    severity=ALERT_TYPES[alert_type],
                )
            )
    for failure in integrity_failures or []:
        kind = failure.get("kind", "")
        if kind == "offset_gap":
            events.append(
                AlertEvent(
                    alert_type="KAFKA_OFFSET_GAP",
                    entity=f"{failure.get('topic')}:{failure.get('partition')}",
                    message=str(failure.get("details", "Kafka offset gap")),
                    severity=ALERT_TYPES["KAFKA_OFFSET_GAP"],
                )
            )
        elif kind == "duplicate_key":
            events.append(
                AlertEvent(
                    alert_type="DUPLICATE_BUSINESS_KEY",
                    entity=str(failure.get("dataset", "unknown")),
                    message=str(
                        failure.get("details", "duplicate business key")
                    ),
                    severity=ALERT_TYPES["DUPLICATE_BUSINESS_KEY"],
                )
            )
        elif kind == "cdf_stalled":
            events.append(
                AlertEvent(
                    alert_type="CDF_PROGRESS_STALLED",
                    entity=str(failure.get("consumer", "unknown")),
                    message=str(failure.get("details", "CDF consumer stalled")),
                    severity=ALERT_TYPES["CDF_PROGRESS_STALLED"],
                )
            )
        elif kind == "correction_incomplete":
            events.append(
                AlertEvent(
                    alert_type="GOLD_CORRECTION_INCOMPLETE",
                    entity=str(failure.get("bar_ts", "unknown")),
                    message=str(
                        failure.get("details", "Gold correction incomplete")
                    ),
                    severity=ALERT_TYPES["GOLD_CORRECTION_INCOMPLETE"],
                )
            )
    for failure in dq_gate_failures or []:
        events.append(
            AlertEvent(
                alert_type="DQ_GATE_FAILED",
                entity=str(failure.get("consumer", "unknown")),
                message=(
                    f"DQ gate {failure.get('status')} for "
                    f"{failure.get('consumer')}: "
                    f"{failure.get('details', '')}"
                ),
                severity=ALERT_TYPES["DQ_GATE_FAILED"],
            )
        )
    if eod_status == "GAP" and eod_trading_date:
        events.append(
            AlertEvent(
                alert_type="EOD_GAP",
                entity=eod_trading_date,
                message=f"EOD gap on {eod_trading_date}: missing slots remain",
                severity=ALERT_TYPES["EOD_GAP"],
            )
        )
    if backlog is not None:
        age = backlog.oldest_pending_age_minutes
        if (
            backlog.open_count > 0
            and age is not None
            and age > backlog_age_threshold_minutes
        ):
            events.append(
                AlertEvent(
                    alert_type="HISTORICAL_BACKLOG_AGING",
                    entity="historical_work_items",
                    message=(
                        f"historical backlog aging: {backlog.open_count} "
                        f"open item(s), oldest pending {age:.0f}m"
                    ),
                    severity=ALERT_TYPES["HISTORICAL_BACKLOG_AGING"],
                )
            )
    for failure in backfill_failures or []:
        events.append(
            AlertEvent(
                alert_type="HISTORICAL_BACKFILL_FAILED",
                entity=str(failure.get("replay_id", "unknown")),
                message=str(failure.get("details", "backfill failed")),
                severity=ALERT_TYPES["HISTORICAL_BACKFILL_FAILED"],
            )
        )
    for check in correction_checks or []:
        if not check.complete:
            events.append(
                AlertEvent(
                    alert_type="GOLD_CORRECTION_INCOMPLETE",
                    entity=check.bar_ts.isoformat(),
                    message=(
                        f"Gold correction incomplete for "
                        f"{check.bar_ts.isoformat()}: "
                        f"{', '.join(check.mismatched) or 'missing MA rows'}"
                    ),
                    severity=ALERT_TYPES["GOLD_CORRECTION_INCOMPLETE"],
                )
            )
    for conflict in conflicts or []:
        events.append(
            AlertEvent(
                alert_type="CORRECTION_CONFLICT",
                entity=str(conflict.get("business_key", "unknown")),
                message=str(
                    conflict.get("details", "correction conflict needs review")
                ),
                severity=ALERT_TYPES["CORRECTION_CONFLICT"],
            )
        )
    for gap in source_unavailable or []:
        events.append(
            AlertEvent(
                alert_type="SOURCE_HISTORY_UNAVAILABLE",
                entity=str(gap.get("entity", "unknown")),
                message=str(gap.get("details", "source history unavailable")),
                severity=ALERT_TYPES["SOURCE_HISTORY_UNAVAILABLE"],
            )
        )
    return events
