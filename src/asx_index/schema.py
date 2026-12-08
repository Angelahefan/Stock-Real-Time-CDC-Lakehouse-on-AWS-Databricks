"""Canonical OHLCV schema for the ASX 200 5-minute index pipeline.

Phase 1: this module is real and tested. Parsing converts source timestamps
to UTC; the schema alone does not normalise timezones.

One row per (symbol, bar_ts). Missing source volume stays NULL — never invent
a zero.
"""

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

OHLCV_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("bar_ts", TimestampType(), nullable=False),
        StructField("open", DoubleType(), nullable=False),
        StructField("high", DoubleType(), nullable=False),
        StructField("low", DoubleType(), nullable=False),
        StructField("close", DoubleType(), nullable=False),
        StructField("volume", LongType(), nullable=True),
    ]
)


def get_schema() -> StructType:
    """Return the canonical OHLCV schema."""
    return OHLCV_SCHEMA
