"""Late-arrival classification and routing tests (Phase 3, §5).

Boundaries, source-lag allowance, clock skew, >24h routing to a
historical work item (not quarantine), stale replay, and the approved
override path. Pure-Python — no Spark/JVM needed.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from asx_index.ops import (
    HistoricalWorkItem,
    validate_work_item_transition,
)
from asx_index.parse import BarRecord, parse_bar
from asx_index.tables import (
    AUTOMATIC_LATE,
    HISTORICAL_PENDING,
    NORMAL,
    SOURCE_LAG_ALLOWANCE_MINUTES,
    SilverCandidate,
    apply_silver_batch,
    classify_arrival,
)

BAR_TS = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)


def _arrival_after(minutes: float) -> datetime:
    return BAR_TS + timedelta(minutes=minutes)


def test_allowance_covers_observed_yahoo_lag() -> None:
    """Phase 2 measured ~20 min Yahoo publication lag; the allowance is
    30 min, so a bar arriving 20 min after bar_ts is still normal."""
    assert SOURCE_LAG_ALLOWANCE_MINUTES == 30
    result = classify_arrival(BAR_TS, _arrival_after(20))
    assert result.category == NORMAL
    assert result.effective_age == timedelta(0)


def test_exactly_30m_effective_is_normal() -> None:
    # Apparent 60 min - 30 min allowance = exactly 30 min effective.
    result = classify_arrival(BAR_TS, _arrival_after(60))
    assert result.effective_age == timedelta(minutes=30)
    assert result.category == NORMAL


def test_just_over_30m_effective_is_automatic_late() -> None:
    result = classify_arrival(BAR_TS, _arrival_after(61))
    assert result.effective_age == timedelta(minutes=31)
    assert result.category == AUTOMATIC_LATE


def test_exactly_24h_effective_is_automatic() -> None:
    # Apparent 24h30m - 30 min allowance = exactly 24 h effective.
    result = classify_arrival(BAR_TS, _arrival_after(24 * 60 + 30))
    assert result.effective_age == timedelta(hours=24)
    assert result.category == AUTOMATIC_LATE


def test_just_over_24h_effective_is_historical_pending() -> None:
    result = classify_arrival(BAR_TS, _arrival_after(24 * 60 + 31))
    assert result.effective_age == timedelta(hours=24, minutes=1)
    assert result.category == HISTORICAL_PENDING


def test_negative_apparent_age_is_clock_skew_not_historical() -> None:
    result = classify_arrival(BAR_TS, BAR_TS - timedelta(minutes=5))
    assert result.clock_skew is True
    assert result.category == NORMAL
    assert result.effective_age == timedelta(0)


def test_historical_pending_bar_is_valid_not_invalid() -> None:
    """A valid bar older than 24h parses fine — age is a routing
    decision, not a data-quality failure."""
    import json

    payload = json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": "2026-12-04T23:00:00Z",
            "open": 8500.0,
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
            "volume": 100,
        }
    ).encode("utf-8")
    bar = parse_bar(payload)
    arrival = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    assert classify_arrival(bar.bar_ts, arrival).category == HISTORICAL_PENDING


def test_historical_pending_creates_work_item_not_quarantine() -> None:
    item = HistoricalWorkItem.from_source(
        symbol="^AXJO",
        bar_ts=datetime(2026, 12, 4, 23, 0, tzinfo=UTC),
        topic="asx_index_5m",
        partition=0,
        offset=99,
        detected_at=datetime(2026, 12, 8, 12, 0, tzinfo=UTC),
        error_details="valid bar older than 24h",
    )
    assert item.work_item_id == "hwi:asx_index_5m:0:99"
    assert item.status == "PENDING"
    # Same source identity always yields the same work-item id:
    # repeated detection must not multiply work items.
    again = HistoricalWorkItem.from_source(
        symbol="^AXJO",
        bar_ts=datetime(2026, 12, 4, 23, 0, tzinfo=UTC),
        topic="asx_index_5m",
        partition=0,
        offset=99,
        detected_at=datetime(2026, 12, 8, 12, 5, tzinfo=UTC),
    )
    assert again.work_item_id == item.work_item_id


def test_work_item_transitions() -> None:
    validate_work_item_transition("PENDING", "APPROVED")
    validate_work_item_transition("APPROVED", "RUNNING")
    validate_work_item_transition("RUNNING", "COMPLETED")
    validate_work_item_transition("FAILED", "RUNNING")
    for bad in [
        ("PENDING", "COMPLETED"),
        ("COMPLETED", "RUNNING"),
        ("UNRECOVERABLE", "PENDING"),
        ("RUNNING", "APPROVED"),
    ]:
        try:
            validate_work_item_transition(*bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f"expected ValueError for {bad}")


def _candidate(offset: int, close: float = 8505.0) -> SilverCandidate:
    return SilverCandidate(
        symbol="^AXJO",
        bar_ts=BAR_TS,
        open=8500.0,
        high=8510.0,
        low=8495.0,
        close=close,
        volume=100,
        topic="asx_index_5m",
        partition=0,
        offset=offset,
    )


def test_stale_bronze_replay_never_overwrites_newer() -> None:
    """Bronze replay preserves the ORIGINAL Kafka offset, so a replayed
    older record loses to the newer accepted offset (ADR-001)."""
    accepted = {("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0)}
    outcome = apply_silver_batch([_candidate(offset=10, close=8505.0)], accepted)
    assert len(outcome.stale) == 1
    assert not outcome.inserts and not outcome.updates


def test_approved_override_updates_old_bar() -> None:
    """An approved Historical Backfill (no Kafka offset, audited replay
    id) may correct an old bar through the same MERGE logic."""
    accepted = {("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0)}
    override = SilverCandidate(
        **{**_candidate(offset=0, close=8505.0).__dict__,
           "approved_override": True, "replay_run_id": "rb-2026-12-08-001"}
    )
    outcome = apply_silver_batch([override], accepted)
    assert len(outcome.updates) == 1
    assert outcome.updates[0].replay_run_id == "rb-2026-12-08-001"


def test_stale_republish_within_24h_follows_automatic_policy() -> None:
    """A Yahoo bar re-published inside the 24h window with changed values
    is processed automatically (its bar_ts, not its new Kafka offset,
    decides the routing). Bars older than 24h route to a work item
    instead — see test_historical_pending_creates_work_item_not_quarantine.
    The remaining open item: a re-publish inside 24h cannot be told
    apart from a genuine correction without producer-side ingestion-mode
    metadata (not emitted by Phase 2); flagged for Phase 5 follow-up."""
    bar_ts = datetime(2026, 12, 8, 10, 0, tzinfo=UTC)
    arrival = bar_ts + timedelta(hours=2)
    assert classify_arrival(bar_ts, arrival).category == AUTOMATIC_LATE


def test_bar_record_from_candidate_keeps_sydney_date() -> None:
    from datetime import date

    candidate = _candidate(offset=10)
    bar = candidate.to_bar_record()
    assert isinstance(bar, BarRecord)
    # 23:00 UTC Dec 7 = 10:00 Sydney Dec 8.
    assert bar.trading_date == date(2026, 12, 8)
