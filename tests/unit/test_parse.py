"""Real schema tests for src/asx_index/schema.py (Phase 1 §F4).

Field names / order / types / nullability are tested on the StructType
itself (no JVM needed). The representative DataFrame test uses the Spark
fixture and is skipped if no JVM is available in this environment.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql.types import DoubleType, LongType, StringType, TimestampType

from asx_index.schema import OHLCV_SCHEMA, get_schema


def test_schema_field_names_and_order() -> None:
    assert [f.name for f in OHLCV_SCHEMA.fields] == [
        "symbol",
        "bar_ts",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ]


def test_schema_field_types() -> None:
    types = {f.name: f.dataType for f in OHLCV_SCHEMA.fields}
    assert isinstance(types["symbol"], StringType)
    assert isinstance(types["bar_ts"], TimestampType)
    for name in ("open", "high", "low", "close"):
        assert isinstance(types[name], DoubleType), name
    assert isinstance(types["volume"], LongType)


def test_schema_nullability() -> None:
    nullable = {f.name: f.nullable for f in OHLCV_SCHEMA.fields}
    assert nullable["volume"] is True  # missing volume stays NULL
    for name in ("symbol", "bar_ts", "open", "high", "low", "close"):
        assert nullable[name] is False, name


def test_get_schema_returns_same_schema() -> None:
    assert get_schema() == OHLCV_SCHEMA


def test_representative_dataframe(spark) -> None:
    rows = [
        (
            "^AXJO",
            datetime(2026, 12, 7, 0, 0, tzinfo=UTC),
            8500.0,
            8510.0,
            8495.0,
            8505.0,
            123456,
        ),
        (
            "^AXJO",
            datetime(2026, 12, 7, 0, 5, tzinfo=UTC),
            8505.0,
            8520.0,
            8500.0,
            8515.0,
            None,  # missing volume stays NULL
        ),
    ]
    df = spark.createDataFrame(rows, schema=OHLCV_SCHEMA)
    assert df.count() == 2
    assert df.schema == OHLCV_SCHEMA
    collected = df.orderBy("bar_ts").collect()
    assert collected[0]["volume"] == 123456
    assert collected[1]["volume"] is None
    assert collected[1]["close"] == 8515.0
"""Parse tests for src/asx_index/parse.py (Phase 3).

Validates the Phase 2 payload contract: JSON object, UTC ISO bar_ts,
finite OHLC, high/low ordering, 5-minute alignment, nullable volume,
Sydney trading-date derivation. Invalid rows raise BarParseError with a
stable rule id; parse_record preserves the raw payload for quarantine.
"""

import json
from datetime import date

import pytest

from asx_index.parse import (
    BarParseError,
    parse_bar,
    parse_record,
)


def _payload(**overrides):
    base = {
        "symbol": "^AXJO",
        "bar_ts": "2026-12-07T23:00:00Z",
        "open": 8500.0,
        "high": 8510.0,
        "low": 8495.0,
        "close": 8505.0,
        "volume": 123456,
    }
    base.update(overrides)
    return json.dumps(base).encode("utf-8")


def test_parse_valid_bar() -> None:
    bar = parse_bar(_payload())
    assert bar.symbol == "^AXJO"
    assert bar.bar_ts.isoformat() == "2026-12-07T23:00:00+00:00"
    assert bar.open == 8500.0 and bar.close == 8505.0
    assert bar.volume == 123456
    # 23:00 UTC = 10:00 Sydney next day (AEDT, UTC+11).
    assert bar.trading_date == date(2026, 12, 8)


def test_parse_missing_volume_stays_null() -> None:
    payload = json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": "2026-12-07T23:00:00Z",
            "open": 8500.0,
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
            "volume": None,
        }
    ).encode("utf-8")
    assert parse_bar(payload).volume is None


def test_parse_zero_volume_is_zero_not_null() -> None:
    assert parse_bar(_payload(volume=0)).volume == 0


def test_parse_offset_timestamp_normalizes_to_utc() -> None:
    bar = parse_bar(_payload(bar_ts="2026-12-08T10:00:00+11:00"))
    assert bar.bar_ts.isoformat() == "2026-12-07T23:00:00+00:00"
    assert bar.trading_date == date(2026, 12, 8)


def test_parse_utc_midnight_boundary_uses_sydney_date() -> None:
    # 13:00 UTC = 00:00 Sydney next day: UTC date is Dec 7, Sydney Dec 8.
    bar = parse_bar(_payload(bar_ts="2026-12-07T13:00:00Z"))
    assert bar.trading_date == date(2026, 12, 8)


def test_parse_dst_change_still_derives_sydney_date() -> None:
    # Sydney DST ends 2026-04-05 03:00 AEDT -> 02:00 AEST; the Sydney
    # calendar date of this bar is still 2026-04-05 either way.
    bar = parse_bar(_payload(bar_ts="2026-04-04T23:00:00Z"))
    assert bar.trading_date == date(2026, 4, 5)


@pytest.mark.parametrize(
    "raw,rule",
    [
        (b"{not json", "E_JSON_MALFORMED"),
        (b"[1, 2, 3]", "E_NOT_OBJECT"),
        (b'{"symbol": "^AXJO"}', "E_MISSING_FIELD"),
        (_payload(symbol=""), "E_INVALID_SYMBOL"),
        (_payload(symbol="^AXJO", bar_ts="2026-12-07 23:00"), "E_INVALID_TIMESTAMP"),
        (_payload(bar_ts="2026-12-07T23:03:00Z"), "E_BAR_ALIGNMENT"),
        (_payload(bar_ts="2026-12-07T23:00:30Z"), "E_BAR_ALIGNMENT"),
        (_payload(high=8490.0), "E_HIGH_LOW_ORDER"),
        (_payload(open=9000.0), "E_OPEN_CLOSE_RANGE"),
        (_payload(close=8000.0), "E_OPEN_CLOSE_RANGE"),
        (_payload(volume=-1), "E_INVALID_VOLUME"),
        (_payload(volume=1.5), "E_INVALID_VOLUME"),
        (_payload(volume=True), "E_INVALID_VOLUME"),
    ],
)
def test_parse_invalid_rows_raise_rule_id(raw: bytes, rule: str) -> None:
    with pytest.raises(BarParseError) as excinfo:
        parse_bar(raw)
    assert excinfo.value.rule_id == rule


def test_parse_non_finite_ohlc_rejected() -> None:
    payload = json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": "2026-12-07T23:00:00Z",
            "open": float("nan"),
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
            "volume": 1,
        }
    ).encode("utf-8")
    with pytest.raises(BarParseError) as excinfo:
        parse_bar(payload)
    assert excinfo.value.rule_id == "E_NON_FINITE_OHLC"


def test_parse_wrong_symbol_rejected_when_expected() -> None:
    with pytest.raises(BarParseError) as excinfo:
        parse_bar(_payload(symbol="^AORD"), expected_symbol="^AXJO")
    assert excinfo.value.rule_id == "E_INVALID_SYMBOL"


def test_parse_record_quarantine_preserves_raw() -> None:
    raw = b"{bad json"
    bar, bad = parse_record(
        raw, topic="asx_index_5m", partition=0, offset=42
    )
    assert bar is None
    assert bad is not None
    assert bad.raw_value == raw
    assert bad.rule_ids == ("E_JSON_MALFORMED",)
    assert bad.topic == "asx_index_5m"
    assert bad.offset == 42
    assert bad.quarantine_id.startswith("asx_index_5m:0:42:")


def test_parse_record_valid_returns_bar_no_quarantine() -> None:
    bar, bad = parse_record(_payload(), topic="asx_index_5m", offset=7)
    assert bad is None
    assert bar is not None and bar.close == 8505.0


def test_bar_fingerprint_is_deterministic() -> None:
    bar = parse_bar(_payload())
    assert bar.fingerprint() == parse_bar(_payload()).fingerprint()
    assert bar.fingerprint() != parse_bar(_payload(close=8506.0)).fingerprint()
