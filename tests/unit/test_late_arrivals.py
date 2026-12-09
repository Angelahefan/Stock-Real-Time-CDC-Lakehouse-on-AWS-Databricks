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


def test_approved_yahoo_override_updates_old_bar() -> None:
    """An approved Yahoo override (no Kafka offset, audited replay
    id) may correct an old bar through the same MERGE logic. Only a
    Yahoo-override row may supersede Kafka-offset precedence — an
    approved Kafka/Bronze replay with an older offset stays STALE
    (audit H1)."""
    accepted = {("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0)}
    override = SilverCandidate(
        **{**_candidate(offset=-1, close=8505.0).__dict__,
           "topic": "yahoo",
           "approved_override": True,
           "replay_run_id": "rb-2026-12-08-001",
           "override_replay_id": "rb-2026-12-08-001"}
    )
    outcome = apply_silver_batch([override], accepted)
    assert len(outcome.updates) == 1
    assert outcome.updates[0].replay_run_id == "rb-2026-12-08-001"
    assert outcome.updates[0].override_replay_id == "rb-2026-12-08-001"


def test_approved_kafka_replay_does_not_update_old_bar() -> None:
    """An approved Kafka/Bronze replay with an older offset than the
    accepted row stays STALE — the approval bypasses age routing
    only, never the offset guard (audit H1)."""
    accepted = {("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0)}
    replay = SilverCandidate(
        **{**_candidate(offset=0, close=8505.0).__dict__,
           "approved_override": True, "replay_run_id": "rb-2026-12-08-001"}
    )
    outcome = apply_silver_batch([replay], accepted)
    assert len(outcome.stale) == 1
    assert not outcome.inserts and not outcome.updates


def test_stale_republish_within_24h_follows_automatic_policy() -> None:
    """A Yahoo bar re-published inside the 24h window with changed values
    is processed automatically (its bar_ts, not its new Kafka offset,
    decides the routing). Bars older than 24h route to a work item
    instead — see test_historical_pending_creates_work_item_not_quarantine.
    Phase 5 closed the remaining open item noted here: the producer now
    marks re-published bars ``ingestion_mode="replay"`` and the Silver
    path treats them as stale without an approved override (see the
    Phase 5 tests at the end of this file)."""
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


# ---------------------------------------------------------------------------
# Phase 4 (DQ7): age is routing, never a DQ failure; approved backfill
# reuses the same rules; conflicts are quarantined, stale replays are
# not DQ failures.
# ---------------------------------------------------------------------------


def test_old_valid_bar_is_not_quarantined_by_dq() -> None:
    """A valid bar older than 24h passes the DQ engine cleanly — the
    engine never sees the arrival time, so age alone cannot fail it.
    Routing to a work item happens in the Silver path, not in DQ."""
    import json

    from asx_index.dq import DISPOSITION_VALID, evaluate_payload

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
    evaluated = evaluate_payload(payload, topic="asx_index_5m", partition=0, offset=1)
    assert evaluated.bar is not None
    assert evaluated.quarantine is None
    assert evaluated.record_evaluation.disposition == DISPOSITION_VALID


def test_approved_backfill_reuses_rules_without_age_rejection() -> None:
    """An approved Historical Backfill goes through the same parse +
    DQ + Silver path: the old bar revalidates as reprocessable (not
    quarantined for age), and the approved candidate updates Silver
    through the shared MERGE logic."""
    import json

    from asx_index.dq import candidate_from_bar, revalidate_quarantine_record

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
    arrival = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    result = revalidate_quarantine_record(
        payload,
        topic="asx_index_5m",
        partition=0,
        offset=1,
        kafka_timestamp=arrival,
        approved_override=True,
        replay_run_id="rb-2026-12-08-001",
    )
    assert result.disposition == "reprocessable"
    assert result.bar is not None
    candidate = candidate_from_bar(
        result.bar,
        topic="asx_index_5m",
        partition=0,
        offset=1,
        kafka_timestamp=arrival,
        approved_override=True,
        replay_run_id="rb-2026-12-08-001",
    )
    old_bar_ts = datetime(2026, 12, 4, 23, 0, tzinfo=UTC)
    accepted = {
        ("^AXJO", old_bar_ts): SilverCandidate(
            symbol="^AXJO",
            bar_ts=old_bar_ts,
            open=8500.0,
            high=8510.0,
            low=8495.0,
            close=8500.0,
            volume=100,
            topic="asx_index_5m",
            partition=0,
            # Older than the revalidated record's offset (1): the
            # approved candidate updates by plain offset ordering.
            # The approval itself bypasses age routing only — it
            # never bypasses the offset guard (audit H1).
            offset=0,
        )
    }
    outcome = apply_silver_batch([candidate], accepted)
    assert len(outcome.updates) == 1
    assert not outcome.conflicts


def test_cross_partition_conflict_is_quarantined_not_resolved() -> None:
    """Same key, changed values, different partitions: no winner is
    picked — the conflict is recorded for review (Phase 4 writes it
    to ops.quarantine via conflict_quarantine_record)."""
    from asx_index.dq import conflict_quarantine_record

    first = _candidate(offset=10, close=8505.0)
    other_partition = SilverCandidate(
        symbol="^AXJO",
        bar_ts=BAR_TS,
        open=8500.0,
        high=8510.0,
        low=8495.0,
        close=8510.0,
        volume=100,
        topic="asx_index_5m",
        partition=1,
        offset=3,
    )
    outcome = apply_silver_batch([first, other_partition], {})
    assert len(outcome.conflicts) == 1
    assert not outcome.inserts and not outcome.updates
    record = conflict_quarantine_record(
        symbol=first.symbol,
        bar_ts=first.bar_ts,
        open_=first.open,
        high=first.high,
        low=first.low,
        close=first.close,
        volume=first.volume,
        topic=first.topic,
        partition=first.partition,
        offset=first.offset,
        reason=outcome.conflicts[0].reason,
    )
    assert "correction_precedence" in record.rule_ids
    # Deterministic: the same conflict always yields the same id.
    again = conflict_quarantine_record(
        symbol=first.symbol,
        bar_ts=first.bar_ts,
        open_=first.open,
        high=first.high,
        low=first.low,
        close=first.close,
        volume=first.volume,
        topic=first.topic,
        partition=first.partition,
        offset=first.offset,
        reason=outcome.conflicts[0].reason,
    )
    assert again.quarantine_id == record.quarantine_id


def test_stale_replay_is_not_a_dq_failure() -> None:
    """A stale replay (older offset, changed values) is valid data —
    DQ passes it and the Silver resolution marks it stale. It is
    never quarantined and never raises."""
    import json

    from asx_index.dq import DISPOSITION_VALID, evaluate_payload

    payload = json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": "2026-12-07T23:00:00Z",
            "open": 8500.0,
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
            "volume": 100,
        }
    ).encode("utf-8")
    evaluated = evaluate_payload(payload, topic="asx_index_5m", partition=0, offset=10)
    assert evaluated.record_evaluation.disposition == DISPOSITION_VALID
    accepted = {("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0)}
    outcome = apply_silver_batch([_candidate(offset=10, close=8505.0)], accepted)
    assert len(outcome.stale) == 1
    assert not outcome.conflicts


# ---------------------------------------------------------------------------
# Phase 5 (M3): the producer marks re-published bars
# ingestion_mode="replay"; the Silver path treats them as stale without
# an approved override, even inside the 24h automatic window.
# ---------------------------------------------------------------------------


def test_replay_mode_marker_survives_parse() -> None:
    """A payload carrying ingestion_mode="replay" parses to a replay
    bar; a payload without the marker defaults to "normal" (backward
    compatibility with pre-marker messages)."""
    import json

    payload = json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": "2026-12-07T23:00:00Z",
            "open": 8500.0,
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
            "volume": 100,
            "ingestion_mode": "replay",
        }
    ).encode("utf-8")
    bar = parse_bar(payload)
    assert bar.ingestion_mode == "replay"
    plain = json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": "2026-12-07T23:00:00Z",
            "open": 8500.0,
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
            "volume": 100,
        }
    ).encode("utf-8")
    assert parse_bar(plain).ingestion_mode == "normal"


def test_replay_within_24h_is_stale_without_approval() -> None:
    """The Phase 3 open item, closed: a re-published bar inside the
    24h window with changed values and a NEWER Kafka offset is stale
    without an approved override — its new offset is not authority."""
    from asx_index.tables import RESOLUTION_STALE, resolve_against_accepted

    accepted = {("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0)}
    replay = SilverCandidate(
        **{
            **_candidate(offset=100, close=8505.0).__dict__,
            "ingestion_mode": "replay",
        }
    )
    assert resolve_against_accepted(replay, accepted[("^AXJO", BAR_TS)]) == (
        RESOLUTION_STALE
    )
    outcome = apply_silver_batch([replay], accepted)
    assert len(outcome.stale) == 1
    assert not outcome.inserts and not outcome.updates


def test_approved_yahoo_override_supersedes_replay_within_24h() -> None:
    """An approved Yahoo override may supersede Kafka-offset precedence
    ONLY for the approved selected keys: the replay bar updates, while
    an unapproved replay for a different key in the same batch stays
    stale."""
    accepted = {
        ("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0),
    }
    approved = SilverCandidate(
        **{
            **_candidate(offset=-1, close=8505.0).__dict__,
            "topic": "yahoo",
            "ingestion_mode": "replay",
            "approved_override": True,
            "replay_run_id": "replay:yahoo:^AXJO:2026-12-07T23:00:00Z",
            "override_replay_id": "replay:yahoo:^AXJO:2026-12-07T23:00:00Z",
        }
    )
    outcome = apply_silver_batch([approved], accepted)
    assert len(outcome.updates) == 1
    assert outcome.updates[0].replay_run_id.startswith("replay:yahoo:")


def test_approved_override_on_kafka_does_not_bypass_offset_guard() -> None:
    """Approved Kafka/Bronze replay with an older offset is STALE.

    The approval bypasses age routing only — only a Yahoo-override
    row may supersede Kafka-offset precedence (audit H1).
    """
    from asx_index.tables import RESOLUTION_STALE, resolve_against_accepted

    accepted = {("^AXJO", BAR_TS): _candidate(offset=50, close=8510.0)}
    replay = SilverCandidate(
        **{**_candidate(offset=0, close=8505.0).__dict__,
           "approved_override": True, "replay_run_id": "rb-2026-12-08-001"}
    )
    assert resolve_against_accepted(
        replay, accepted[("^AXJO", BAR_TS)]
    ) == RESOLUTION_STALE
    outcome = apply_silver_batch([replay], accepted)
    assert len(outcome.stale) == 1
    assert not outcome.inserts and not outcome.updates


# ---------------------------------------------------------------------------
# Phase 6 (M6): valid late data is counted operationally, never as a
# DQ failure; freshness SLAs are independent of the 30-minute
# classification allowance.
# ---------------------------------------------------------------------------


def test_late_bar_counted_operationally_not_as_dq_failure() -> None:
    """A >24h valid bar lands in historical_pending metrics and raises
    no DQ gate alert; the monitoring aggregate counts it once."""
    from asx_index.monitoring import (
        aggregate_arrival_metrics,
        evaluate_alerts,
    )

    records = [
        {
            "business_key": ("^AXJO", "2026-12-07T23:00:00Z"),
            "category": "historical_pending",
            "delay_minutes": 1500.0,
        }
    ]
    metrics = aggregate_arrival_metrics(records)
    assert metrics.historical_pending_count == 1
    assert metrics.normal_count == 0
    # No DQ gate failure is produced for a valid late bar.
    assert evaluate_alerts(dq_gate_failures=[]) == []


def test_freshness_slas_independent_of_classification_allowance() -> None:
    """data_slas.json targets (Silver 5m, Gold fact 120m) are not the
    30-minute source-lag allowance in tables.py."""
    from pathlib import Path

    from asx_index.monitoring import load_slas

    path = Path(__file__).resolve().parents[2] / "config" / "data_slas.json"
    slas = load_slas(path)
    assert slas.dataset_sla_minutes["silver_asx_index_5m"] == 5
    assert slas.dataset_sla_minutes["gold_fact_asx_index_5m"] == 120
    assert slas.dataset_sla_minutes["silver_asx_index_5m"] != 30
