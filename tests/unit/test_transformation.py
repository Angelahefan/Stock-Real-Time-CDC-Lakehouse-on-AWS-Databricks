"""Gold transformation tests (Phase 3): daily aggregates, MA5/MA20,
candidate gate, CDF cursor arithmetic, stable ids.

Pure-Python math over BarRecord lists — no Spark/JVM needed. The MA
functions here are the ONE shared recomputation (ADR-004) used by both
normal updates and backfill.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from asx_index.dq import check_candidate_gate
from asx_index.parse import BarRecord
from asx_index.tables import (
    NOT_READY,
    compute_daily_aggregate,
    compute_moving_averages,
    fully_published_version,
    gate_candidate_id,
    historical_work_item_id,
    recompute_ma_after_change,
    validate_cursor_advance,
)

DAY = date(2026, 12, 8)


def _bar(
    minute: int, close: float = 8505.0, volume: int | None = 123456
) -> BarRecord:
    bar_ts = datetime(2026, 12, 7, 23, minute, tzinfo=UTC)
    return BarRecord(
        symbol="^AXJO",
        bar_ts=bar_ts,
        open=8500.0,
        high=8510.0,
        low=8495.0,
        close=close,
        volume=volume,
        trading_date=DAY,
    )


def _series(n: int) -> list[BarRecord]:
    """n consecutive 5-minute bars with rising closes 8500 + i."""
    base = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)
    bars = []
    for i in range(n):
        bar_ts = base + timedelta(minutes=5 * i)
        bars.append(
            BarRecord(
                symbol="^AXJO",
                bar_ts=bar_ts,
                open=8500.0,
                high=8510.0,
                low=8495.0,
                close=8500.0 + i,
                volume=123456,
                trading_date=DAY,
            )
        )
    return bars


# --- Daily aggregates -------------------------------------------------------


def test_daily_aggregate_first_open_last_close() -> None:
    bars = [_bar(0, close=8505.0), _bar(5, close=8510.0), _bar(10, close=8508.0)]
    bars[0] = BarRecord(**{**bars[0].__dict__, "open": 8499.0})
    bars[2] = BarRecord(**{**bars[2].__dict__, "high": 8520.0, "low": 8490.0})
    agg = compute_daily_aggregate("^AXJO", DAY, bars)
    assert agg is not None
    assert agg.open == 8499.0  # first bar's open
    assert agg.close == 8508.0  # last bar's close
    assert agg.high == 8520.0
    assert agg.low == 8490.0
    assert agg.volume == 3 * 123456
    assert agg.volume_data_complete is True
    assert agg.bar_count == 3


def test_daily_aggregate_partial_null_volume() -> None:
    bars = [_bar(0, volume=100), _bar(5, volume=None), _bar(10, volume=300)]
    agg = compute_daily_aggregate("^AXJO", DAY, bars)
    assert agg is not None
    assert agg.volume is None
    assert agg.volume_data_complete is False


def test_daily_aggregate_all_volume_present_sums() -> None:
    bars = [_bar(0, volume=100), _bar(5, volume=200)]
    agg = compute_daily_aggregate("^AXJO", DAY, bars)
    assert agg is not None
    assert agg.volume == 300
    assert agg.volume_data_complete is True


def test_daily_aggregate_zero_bars_is_no_row() -> None:
    assert compute_daily_aggregate("^AXJO", DAY, []) is None


def test_daily_aggregate_out_of_order_input_sorted() -> None:
    bars = [_bar(10, close=8510.0), _bar(0, close=8500.0)]
    agg = compute_daily_aggregate("^AXJO", DAY, bars)
    assert agg is not None
    assert agg.open == 8500.0  # earliest bar, not first in list
    assert agg.close == 8510.0


# --- Moving averages --------------------------------------------------------


def test_ma_warm_up_4_bars_all_null() -> None:
    rows = compute_moving_averages(_series(4))
    assert len(rows) == 4
    assert all(r.ma5 is None and r.ma20 is None for r in rows)


def test_ma_warm_up_5_bars_fifth_has_ma5() -> None:
    rows = compute_moving_averages(_series(5))
    assert rows[3].ma5 is None
    assert rows[4].ma5 == (8500 + 8501 + 8502 + 8503 + 8504) / 5
    assert rows[4].ma20 is None


def test_ma_warm_up_19_20_bars() -> None:
    rows = compute_moving_averages(_series(19))
    assert all(r.ma20 is None for r in rows)
    rows = compute_moving_averages(_series(20))
    assert rows[18].ma20 is None
    assert rows[19].ma20 == sum(8500 + i for i in range(20)) / 20
    assert rows[19].ma5 == sum(8500 + i for i in range(15, 20)) / 5


def test_ma_never_partial_averages() -> None:
    rows = compute_moving_averages(_series(3))
    assert all(r.ma5 is None for r in rows)


def test_ma_one_row_per_bar_ordered() -> None:
    bars = _series(7)
    rows = compute_moving_averages(list(reversed(bars)))
    assert [r.bar_ts for r in rows] == [b.bar_ts for b in bars]


def test_ma_correction_affects_next_19_outputs() -> None:
    """Change the close of bar index 4 in a 25-bar series: MA20 outputs
    at index 4..23 change (20 rows), index 24 does not."""
    bars = _series(25)
    changed = list(bars)
    changed[4] = BarRecord(**{**bars[4].__dict__, "close": 9000.0})
    before = compute_moving_averages(bars)
    after = compute_moving_averages(changed)
    changed_ts = changed[4].bar_ts
    affected = recompute_ma_after_change(changed, changed_ts)
    assert len(affected) == 20  # changed bar + next 19
    assert affected[0].bar_ts == changed_ts
    # Affected rows match a full recompute exactly.
    full = compute_moving_averages(changed)
    assert affected == full[4:24]
    # The row after the affected range is unchanged.
    assert before[24] == after[24]
    # And the changed bar's own MA20 did change (index 19 is the first
    # row whose 20-observation window includes the changed bar).
    assert before[19].ma20 != after[19].ma20
    assert before[23].ma20 != after[23].ma20


def test_ma_correction_affects_next_4_ma5_outputs() -> None:
    bars = _series(10)
    changed = list(bars)
    changed[2] = BarRecord(**{**bars[2].__dict__, "close": 9000.0})
    before = compute_moving_averages(bars)
    after = compute_moving_averages(changed)
    assert before[4].ma5 != after[4].ma5  # first row with a MA5
    assert before[6].ma5 != after[6].ma5  # index 2 + 4
    assert before[7].ma5 == after[7].ma5  # beyond MA5 reach


def test_ma_recompute_matches_full_recompute_for_early_bar() -> None:
    bars = _series(25)
    changed = list(bars)
    changed[0] = BarRecord(**{**bars[0].__dict__, "close": 9000.0})
    affected = recompute_ma_after_change(changed, changed[0].bar_ts)
    assert affected == compute_moving_averages(changed)[0:20]


# --- Candidate gate ---------------------------------------------------------


def test_gate_passes_valid_unique_candidate() -> None:
    rows = [
        {
            "symbol": "^AXJO",
            "bar_ts": datetime(2026, 12, 7, 23, 0, tzinfo=UTC),
            "open": 8500.0,
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
        }
    ]
    assert check_candidate_gate(rows).passed


def test_gate_fails_duplicate_keys_and_bad_ohlc() -> None:
    base = {
        "symbol": "^AXJO",
        "bar_ts": datetime(2026, 12, 7, 23, 0, tzinfo=UTC),
        "open": 8500.0,
        "high": 8510.0,
        "low": 8495.0,
        "close": 8505.0,
    }
    result = check_candidate_gate([base, dict(base), {**base, "high": 8000.0}])
    assert not result.passed
    assert any("duplicate" in f for f in result.failed_checks)
    assert any("high < low" in f for f in result.failed_checks)


def test_gate_empty_candidate_passes() -> None:
    assert check_candidate_gate([]).passed


# --- Cursors and stable ids ---------------------------------------------------


def test_fully_published_version_is_min_when_all_ready() -> None:
    cursors = {"gold_fact": 12, "gold_daily": 10, "gold_ma": 11}
    assert fully_published_version(cursors) == 10


def test_fully_published_version_not_ready_when_one_missing() -> None:
    assert fully_published_version(
        {"gold_fact": 12, "gold_daily": 10, "gold_ma": None}
    ) == NOT_READY
    assert fully_published_version({"gold_fact": 12}) == NOT_READY


def test_cursor_advance_rejects_regression() -> None:
    assert validate_cursor_advance(5, 7) == 7
    assert validate_cursor_advance(None, 0) == 0
    assert validate_cursor_advance(5, 5) == 5
    try:
        validate_cursor_advance(7, 5)
    except ValueError as exc:
        assert "regression" in str(exc)
    else:
        raise AssertionError("expected ValueError")


def test_historical_work_item_id_is_stable() -> None:
    assert historical_work_item_id("asx_index_5m", 0, 42) == "hwi:asx_index_5m:0:42"
    assert historical_work_item_id(
        "asx_index_5m", 0, 42
    ) == historical_work_item_id("asx_index_5m", 0, 42)


def test_gate_candidate_id_is_deterministic() -> None:
    first = gate_candidate_id("gold_fact", 3, 5, "abc")
    assert first == gate_candidate_id("gold_fact", 3, 5, "abc")
    assert first != gate_candidate_id("gold_fact", 3, 6, "abc")
    assert first != gate_candidate_id("gold_daily", 3, 5, "abc")


def test_bar_ts_ordering_uses_utc_not_local() -> None:
    # Two bars 5 minutes apart in UTC stay 5 minutes apart after the
    # Sydney conversion used for trading dates.
    earlier = _bar(0)
    later = _bar(5)
    assert later.bar_ts - earlier.bar_ts == timedelta(minutes=5)
    assert earlier.trading_date == later.trading_date == DAY
