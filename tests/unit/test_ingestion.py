"""Unit tests for Phase 2 ingestion (Yahoo -> Kafka).

Normalization, session/DST, timestamps, payload fixtures, invalid rows,
empty results, replay ranges and dry-run behaviour. No broker or network
access is needed: the Yahoo source and the Kafka producer are injected.
"""

from __future__ import annotations

import io
import json
import math
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from asx_index.config import ConfigError, load_config
from ingestion.intraday_index_ingest import (
    DEFAULT_REPLAY_DAYS,
    Bar,
    IngestionError,
    fetch_bars,
    in_session,
    load_ingestion_config,
    normalize_bars,
    parse_replay_range,
    run_once,
    serialize_bar,
)

SYDNEY = ZoneInfo("Australia/Sydney")
SYMBOL = "^AXJO"


def sydney_dt(
    year: int, month: int, day: int, hour: int, minute: int, second: int = 0
) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=SYDNEY)


def make_frame(rows, symbol: str = SYMBOL, multiindex: bool = False) -> pd.DataFrame:
    """Build a Yahoo-like frame.

    ``rows``: (Sydney datetime, open, high, low, close, volume). Volume may
    be None. Index is tz-aware Australia/Sydney, like yfinance returns.
    """
    index = pd.DatetimeIndex([r[0] for r in rows])
    frame = pd.DataFrame(
        {
            "Open": [r[1] for r in rows],
            "High": [r[2] for r in rows],
            "Low": [r[3] for r in rows],
            "Close": [r[4] for r in rows],
            "Volume": [r[5] for r in rows],
        },
        index=index,
    )
    if multiindex:
        frame.columns = pd.MultiIndex.from_product(
            [list(frame.columns), [symbol]]
        )
    return frame


def good_row(ts: datetime, close: float = 8505.0) -> tuple:
    return (ts, 8500.0, 8510.0, 8495.0, close, 123456)


@pytest.fixture(scope="module")
def config() -> dict:
    return load_ingestion_config()


def test_config_loads_symbol_topic_session(config) -> None:
    assert config["symbol"] == SYMBOL
    assert config["kafka_topic"] == "asx_index_5m"
    assert config["interval"] == "5m"
    assert config["session_start"] == "10:00"
    assert config["session_end"] == "16:00"


# --- normalization --------------------------------------------------------


def test_normalize_flat_frame_converts_sydney_to_utc() -> None:
    # 2026-12-08 is AEDT (+11): 10:00 Sydney == 23:00 UTC the day before.
    frame = make_frame([good_row(sydney_dt(2026, 12, 8, 10, 0))])
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert len(result.bars) == 1
    bar = result.bars[0]
    assert bar.bar_ts == datetime(2026, 12, 7, 23, 0, tzinfo=UTC)
    assert bar.symbol == SYMBOL
    assert (bar.open, bar.high, bar.low, bar.close) == (8500.0, 8510.0, 8495.0, 8505.0)
    assert bar.volume == 123456
    assert result.rejected == []


def test_normalize_multiindex_frame() -> None:
    frame = make_frame(
        [good_row(sydney_dt(2026, 12, 8, 10, 0))], multiindex=True
    )
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert len(result.bars) == 1
    assert result.bars[0].bar_ts == datetime(2026, 12, 7, 23, 0, tzinfo=UTC)


def test_completed_bar_cutoff_with_publication_lag() -> None:
    # Bar 10:00-10:05 completes at 10:05; with the 60 s safety lag it is
    # publishable from 10:06:00 Sydney.
    frame = make_frame([good_row(sydney_dt(2026, 12, 8, 10, 0))])
    too_early = sydney_dt(2026, 12, 8, 10, 5, 59).astimezone(UTC)
    result = normalize_bars(frame, SYMBOL, too_early)
    assert result.bars == []
    assert result.not_yet_complete == 1
    assert result.rejected == []

    just_in_time = sydney_dt(2026, 12, 8, 10, 6, 0).astimezone(UTC)
    result = normalize_bars(frame, SYMBOL, just_in_time)
    assert len(result.bars) == 1
    assert result.not_yet_complete == 0


def test_dst_end_april_converts_correctly() -> None:
    # DST ends first Sunday of April 2026 (Apr 5, 03:00 -> 02:00).
    # Thursday Apr 2 is still AEDT (+11; Apr 3 is Good Friday holiday);
    # Tuesday Apr 7 is AEST (+10; Apr 6 is Easter Monday).
    thursday = make_frame([good_row(sydney_dt(2026, 4, 2, 10, 0))])
    tuesday = make_frame([good_row(sydney_dt(2026, 4, 7, 10, 0))])
    now = datetime(2026, 4, 8, 0, 0, tzinfo=UTC)
    assert normalize_bars(thursday, SYMBOL, now).bars[0].bar_ts == datetime(
        2026, 4, 1, 23, 0, tzinfo=UTC
    )
    assert normalize_bars(tuesday, SYMBOL, now).bars[0].bar_ts == datetime(
        2026, 4, 7, 0, 0, tzinfo=UTC
    )


def test_dst_start_october_converts_correctly() -> None:
    # DST starts first Sunday of October 2026 (Oct 4, 02:00 -> 03:00).
    friday = make_frame([good_row(sydney_dt(2026, 10, 2, 10, 0))])
    monday = make_frame([good_row(sydney_dt(2026, 10, 5, 10, 0))])
    now = datetime(2026, 10, 6, 0, 0, tzinfo=UTC)
    assert normalize_bars(friday, SYMBOL, now).bars[0].bar_ts == datetime(
        2026, 10, 2, 0, 0, tzinfo=UTC
    )
    assert normalize_bars(monday, SYMBOL, now).bars[0].bar_ts == datetime(
        2026, 10, 4, 23, 0, tzinfo=UTC
    )


def test_null_volume_preserved_not_invented() -> None:
    row = (sydney_dt(2026, 12, 8, 10, 0), 8500.0, 8510.0, 8495.0, 8505.0, None)
    frame = make_frame([row])
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert len(result.bars) == 1
    assert result.bars[0].volume is None
    _, value = serialize_bar(result.bars[0])
    assert json.loads(value)["volume"] is None


def test_zero_volume_kept_as_zero() -> None:
    # ^AXJO (an index) reports volume 0 in Yahoo; 0 is data, not "missing".
    row = (sydney_dt(2026, 12, 8, 10, 0), 8500.0, 8510.0, 8495.0, 8505.0, 0)
    frame = make_frame([row])
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert result.bars[0].volume == 0


def test_invalid_rows_rejected_and_valid_row_kept() -> None:
    base = sydney_dt(2026, 12, 8, 10, 0)
    rows = [
        good_row(base),  # valid
        (base + timedelta(minutes=5), math.nan, 8510.0, 8495.0, 8505.0, 1),
        (base + timedelta(minutes=10), 8500.0, 8510.0, 8495.0, 8505.0, -3),
        (base + timedelta(minutes=15), 8500.0, 8510.0, 8495.0, 8505.0, 1.5),
        (base + timedelta(minutes=20), 8500.0, 8490.0, 8495.0, 8505.0, 1),
        (base + timedelta(minutes=23), 8500.0, 8510.0, 8495.0, 8505.0, 1),
    ]
    frame = make_frame(rows)
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert len(result.bars) == 1
    assert len(result.rejected) == 5
    reasons = " | ".join(r.reason for r in result.rejected)
    assert "non-finite OHLC" in reasons
    assert "invalid volume" in reasons
    assert "inconsistent OHLC" in reasons
    assert "not 5-minute aligned" in reasons


def test_identical_duplicates_deduplicated() -> None:
    row = good_row(sydney_dt(2026, 12, 8, 10, 0))
    frame = make_frame([row, row])
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert len(result.bars) == 1
    assert result.duplicates_dropped == 1
    assert result.rejected == []


def test_conflicting_duplicate_rejected() -> None:
    ts = sydney_dt(2026, 12, 8, 10, 0)
    frame = make_frame([good_row(ts, close=8505.0), good_row(ts, close=8506.0)])
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert len(result.bars) == 1
    assert result.bars[0].close == 8505.0  # first wins, deterministically
    assert len(result.rejected) == 1
    assert "conflicting duplicate" in result.rejected[0].reason


def test_empty_frame_yields_no_bars() -> None:
    result = normalize_bars(pd.DataFrame(), SYMBOL, datetime.now(UTC))
    assert result.bars == [] and result.rejected == []


def test_bars_sorted_by_bar_ts() -> None:
    rows = [
        good_row(sydney_dt(2026, 12, 8, 10, 10)),
        good_row(sydney_dt(2026, 12, 8, 10, 0)),
        good_row(sydney_dt(2026, 12, 8, 10, 5)),
    ]
    frame = make_frame(rows)
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = normalize_bars(frame, SYMBOL, now)
    assert [b.bar_ts.minute for b in result.bars] == [0, 5, 10]


# --- serialization --------------------------------------------------------


def test_serialize_bar_deterministic_key_and_json() -> None:
    bar = Bar(
        SYMBOL, datetime(2026, 12, 7, 23, 0, tzinfo=UTC),
        8500.0, 8510.0, 8495.0, 8505.0, None,
    )
    key, value = serialize_bar(bar)
    assert key == "^AXJO|2026-12-07T23:00:00Z"
    assert value == (
        b'{"bar_ts":"2026-12-07T23:00:00Z","close":8505.0,'
        b'"high":8510.0,"low":8495.0,"open":8500.0,'
        b'"symbol":"^AXJO","volume":null}'
    )
    assert serialize_bar(bar) == (key, value)  # deterministic


# --- session policy -------------------------------------------------------


def test_in_session_weekday(config) -> None:
    # Monday 2026-12-07 10:30 Sydney == 2026-12-06 23:30 UTC.
    assert in_session(datetime(2026, 12, 6, 23, 30, tzinfo=UTC), config) is True
    assert in_session(datetime(2026, 12, 6, 22, 59, tzinfo=UTC), config) is False
    # 16:05 and 16:29 Sydney are inside the 30-min post-close grace;
    # 16:31 is not.
    assert in_session(datetime(2026, 12, 7, 5, 5, tzinfo=UTC), config) is True
    assert in_session(datetime(2026, 12, 7, 5, 29, tzinfo=UTC), config) is True
    assert in_session(datetime(2026, 12, 7, 5, 31, tzinfo=UTC), config) is False


def test_in_session_weekend_is_false(config) -> None:
    # Saturday 2026-12-12 11:00 Sydney == 2026-12-12 00:00 UTC.
    assert in_session(datetime(2026, 12, 12, 0, 0, tzinfo=UTC), config) is False


# --- fetch retry ----------------------------------------------------------


def test_fetch_bars_retries_then_succeeds() -> None:
    frame = make_frame([good_row(sydney_dt(2026, 12, 8, 10, 0))])
    calls = {"n": 0}
    delays: list[float] = []

    def flaky(*_args):
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("yahoo timeout")
        return frame

    got = fetch_bars(
        SYMBOL, downloader=flaky, sleep=delays.append, attempts=3
    )
    assert got is frame
    assert calls["n"] == 3
    assert len(delays) == 2  # two bounded backoffs before the success
    assert all(0 < d <= 31 for d in delays)


def test_fetch_bars_gives_up_after_three_attempts() -> None:
    calls = {"n": 0}

    def always_fails(*_args):
        calls["n"] += 1
        raise ConnectionError("yahoo down")

    with pytest.raises(IngestionError, match="after 3 attempts"):
        fetch_bars(SYMBOL, downloader=always_fails, sleep=lambda _: None)
    assert calls["n"] == 3


# --- run_once -------------------------------------------------------------


def _source_frame() -> pd.DataFrame:
    return make_frame(
        [
            good_row(sydney_dt(2026, 12, 8, 10, 0)),
            good_row(sydney_dt(2026, 12, 8, 10, 5)),
        ]
    )


def test_run_once_dry_run_never_builds_producer(config) -> None:
    built = {"n": 0}

    def producer_factory():
        built["n"] += 1
        raise AssertionError("producer must not be constructed in dry-run")

    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)  # Monday 15:00 Sydney
    out = io.StringIO()
    result = run_once(
        config, now=now, dry_run=True, source=lambda *_a: _source_frame(),
        producer_factory=producer_factory, out=out,
    )
    assert built["n"] == 0
    assert result.status == "dry_run"
    assert result.published == 2
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    assert [line["bar_ts"] for line in lines] == [
        "2026-12-07T23:00:00Z", "2026-12-07T23:05:00Z",
    ]
    assert all(line["symbol"] == SYMBOL for line in lines)


def test_run_once_skipped_outside_session(config) -> None:
    called = {"n": 0}

    def source(*_args):
        called["n"] += 1
        return _source_frame()

    # Sunday 2026-12-13 11:00 Sydney == 2026-12-13 00:00 UTC.
    result = run_once(
        config, now=datetime(2026, 12, 13, 0, 0, tzinfo=UTC), source=source
    )
    assert result.status == "skipped_outside_session"
    assert called["n"] == 0


def test_run_once_publishes_with_mock_producer(config) -> None:
    from test_kafka_producer import FakeProducer

    producer = FakeProducer()
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = run_once(
        config, now=now, source=lambda *_a: _source_frame(),
        producer_factory=lambda: producer, admin_check=False,
    )
    assert result.status == "published"
    assert result.acked == 2
    assert result.failed == 0
    assert len(producer.messages) == 2
    assert producer.messages[0]["topic"] == "asx_index_5m"
    assert producer.messages[0]["key"] == b"^AXJO|2026-12-07T23:00:00Z"


def test_run_once_no_bars_is_not_an_error(config) -> None:
    now = datetime(2026, 12, 8, 4, 0, tzinfo=UTC)
    result = run_once(
        config, now=now, source=lambda *_a: pd.DataFrame(),
        producer_factory=lambda: (_ for _ in ()).throw(
            AssertionError("no producer needed")
        ),
        admin_check=False,
    )
    assert result.status == "no_bars"


def test_run_once_replay_bypasses_session_guard(config) -> None:
    called = {"n": 0}

    def source(*_args):
        called["n"] += 1
        return _source_frame()

    # Sunday: replay is allowed outside market hours.
    start = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)
    end = datetime(2026, 12, 7, 23, 30, tzinfo=UTC)
    out = io.StringIO()
    result = run_once(
        config, now=datetime(2026, 12, 13, 0, 0, tzinfo=UTC),
        dry_run=True, replay=(start, end), source=source, out=out,
    )
    assert called["n"] == 1
    assert result.status == "dry_run"
    assert result.published == 2


# --- replay range ---------------------------------------------------------


def test_parse_replay_range_valid() -> None:
    start, end = parse_replay_range(
        "2026-12-01T00:00:00Z", "2026-12-03T00:00:00Z"
    )
    assert (start, end) == (
        datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 3, tzinfo=UTC),
    )


def test_parse_replay_range_rejects_naive() -> None:
    with pytest.raises(IngestionError, match="timezone-aware"):
        parse_replay_range("2026-12-01T00:00:00", "2026-12-03T00:00:00")


def test_parse_replay_range_rejects_reversed() -> None:
    with pytest.raises(IngestionError, match="earlier"):
        parse_replay_range("2026-12-03T00:00:00Z", "2026-12-01T00:00:00Z")


def test_parse_replay_range_rejects_too_long() -> None:
    with pytest.raises(IngestionError, match="exceeds 60 days"):
        parse_replay_range("2026-01-01T00:00:00Z", "2026-12-01T00:00:00Z")


def test_default_replay_days_constant() -> None:
    assert DEFAULT_REPLAY_DAYS == 5


def test_load_config_rejects_missing_file() -> None:
    with pytest.raises(ConfigError):
        load_config("/definitely/not/a/real/config.json")


def test_in_session_early_close_and_holiday(config) -> None:
    # 2026-12-24 early close 14:10 Sydney: 14:20 in grace, 15:45 not.
    assert in_session(datetime(2026, 12, 24, 3, 20, tzinfo=UTC), config) is True
    assert in_session(datetime(2026, 12, 24, 4, 45, tzinfo=UTC), config) is False
    # 2026-12-31 same; 2026-12-25 Christmas closed all day.
    assert in_session(datetime(2026, 12, 31, 4, 45, tzinfo=UTC), config) is False
    assert in_session(datetime(2026, 12, 25, 0, 0, tzinfo=UTC), config) is False


def test_normalize_drops_post_early_close_bar() -> None:
    rows = [
        (sydney_dt(2026, 12, 24, 14, 5), 8500.0, 8510.0, 8495.0, 8505.0, None),
        (sydney_dt(2026, 12, 24, 14, 10), 8500.0, 8510.0, 8495.0, 8505.0, None),
        (sydney_dt(2026, 12, 24, 15, 45), 8500.0, 8510.0, 8495.0, 8505.0, None),
    ]
    result = normalize_bars(
        make_frame(rows), SYMBOL, datetime(2026, 12, 24, 6, 0, tzinfo=UTC)
    )
    assert len(result.bars) == 2
    assert [r.reason for r in result.rejected] == [
        "bar outside calendar session (post-close)"
    ]
