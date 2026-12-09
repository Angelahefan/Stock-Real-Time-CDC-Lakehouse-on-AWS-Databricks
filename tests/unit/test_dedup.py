"""Dedup and Last Arrival Wins tests (Phase 3, ADR-001).

Pure-Python: same-batch dedup, cross-batch resolution against accepted
Silver rows, stale replay, cross-partition conflicts, approved override.
No Spark/JVM needed.
"""

from __future__ import annotations

from datetime import UTC, datetime

from asx_index.tables import (
    RESOLUTION_CONFLICT,
    RESOLUTION_NOOP,
    RESOLUTION_STALE,
    RESOLUTION_UPDATE,
    SilverCandidate,
    apply_silver_batch,
    dedup_candidates,
    resolve_against_accepted,
)

TS0 = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)
TS1 = datetime(2026, 12, 7, 23, 5, tzinfo=UTC)


def _candidate(
    bar_ts: datetime = TS0,
    close: float = 8505.0,
    offset: int = 10,
    partition: int = 0,
    topic: str = "asx_index_5m",
    **overrides,
) -> SilverCandidate:
    values = {
        "symbol": "^AXJO",
        "bar_ts": bar_ts,
        "open": 8500.0,
        "high": 8510.0,
        "low": 8495.0,
        "close": close,
        "volume": 123456,
        "topic": topic,
        "partition": partition,
        "offset": offset,
    }
    values.update(overrides)
    return SilverCandidate(**values)


def test_same_key_same_values_one_winner() -> None:
    result = dedup_candidates([_candidate(offset=10), _candidate(offset=11)])
    assert len(result.winners) == 1
    assert result.winners[0].offset == 11  # latest provenance wins
    assert result.conflicts == []


def test_same_key_changed_values_same_partition_max_offset_wins() -> None:
    result = dedup_candidates(
        [_candidate(close=8505.0, offset=10), _candidate(close=8510.0, offset=12)]
    )
    assert len(result.winners) == 1
    assert result.winners[0].close == 8510.0
    assert result.winners[0].offset == 12


def test_same_key_changed_values_cross_partition_is_conflict() -> None:
    result = dedup_candidates(
        [
            _candidate(close=8505.0, offset=10, partition=0),
            _candidate(close=8510.0, offset=3, partition=1),
        ]
    )
    assert result.winners == []
    assert len(result.conflicts) == 1
    assert result.conflicts[0].key == ("^AXJO", TS0)


def test_same_key_identical_values_cross_partition_no_conflict() -> None:
    result = dedup_candidates(
        [
            _candidate(offset=10, partition=0),
            _candidate(offset=3, partition=1),
        ]
    )
    assert len(result.winners) == 1
    assert result.conflicts == []


def test_resolve_no_accepted_row_is_update() -> None:
    assert resolve_against_accepted(_candidate(), None) == RESOLUTION_UPDATE


def test_resolve_identical_is_noop() -> None:
    accepted = _candidate(offset=10)
    assert resolve_against_accepted(_candidate(offset=11), accepted) == RESOLUTION_NOOP


def test_resolve_newer_offset_changed_is_update() -> None:
    accepted = _candidate(close=8505.0, offset=10)
    incoming = _candidate(close=8510.0, offset=12)
    assert resolve_against_accepted(incoming, accepted) == RESOLUTION_UPDATE


def test_resolve_older_offset_changed_is_stale() -> None:
    accepted = _candidate(close=8510.0, offset=12)
    incoming = _candidate(close=8505.0, offset=10)
    assert resolve_against_accepted(incoming, accepted) == RESOLUTION_STALE


def test_resolve_equal_offset_changed_is_stale() -> None:
    accepted = _candidate(close=8510.0, offset=12)
    incoming = _candidate(close=8505.0, offset=12)
    assert resolve_against_accepted(incoming, accepted) == RESOLUTION_STALE


def test_resolve_cross_partition_changed_is_conflict() -> None:
    accepted = _candidate(close=8505.0, offset=10, partition=0)
    incoming = _candidate(close=8510.0, offset=3, partition=1)
    assert resolve_against_accepted(incoming, accepted) == RESOLUTION_CONFLICT


def test_resolve_approved_yahoo_override_updates_despite_older_offset() -> None:
    """Approved Yahoo override beats a newer accepted Kafka offset.

    Offset-guard bypass is reserved for Yahoo-override rows (topic
    "yahoo", sentinel offset -1) within an approved replay — audit
    H1. A plain approved Kafka replay with an older offset is STALE.
    """
    accepted = _candidate(close=8510.0, offset=12)
    yahoo = _candidate(
        close=8505.0,
        topic="yahoo",
        offset=-1,
        approved_override=True,
        replay_run_id="rb-001",
        override_replay_id="rb-001",
    )
    assert resolve_against_accepted(yahoo, accepted) == RESOLUTION_UPDATE


def test_resolve_approved_override_on_kafka_does_not_bypass_offset_guard() -> None:
    """Approved override alone never bypasses the offset guard.

    An approved Kafka/Bronze replay with an older offset than the
    accepted row stays STALE — only a Yahoo override row may
    supersede Kafka-offset precedence (audit H1).
    """
    accepted = _candidate(close=8510.0, offset=12)
    replay = _candidate(
        close=8505.0, offset=5, approved_override=True, replay_run_id="rb-001"
    )
    assert resolve_against_accepted(replay, accepted) == RESOLUTION_STALE


def test_apply_batch_replay_is_idempotent() -> None:
    """Same batch twice: first run inserts, second run is all no-ops."""
    accepted: dict = {}
    first = apply_silver_batch([_candidate()], accepted)
    assert len(first.inserts) == 1 and not first.updates
    accepted[_candidate().key] = first.inserts[0]
    second = apply_silver_batch([_candidate(offset=11)], accepted)
    assert len(second.noops) == 1
    assert not second.inserts and not second.updates and not second.stale


def test_apply_batch_mixed_outcomes() -> None:
    accepted = {
        ("^AXJO", TS0): _candidate(close=8510.0, offset=12),
        ("^AXJO", TS1): _candidate(bar_ts=TS1, close=8505.0, offset=20),
    }
    outcome = apply_silver_batch(
        [
            _candidate(close=8505.0, offset=10),  # stale: older offset
            _candidate(bar_ts=TS1, close=8505.0, offset=21),  # noop: identical
        ],
        accepted,
    )
    assert len(outcome.stale) == 1
    assert len(outcome.noops) == 1
    assert not outcome.inserts and not outcome.updates
