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
