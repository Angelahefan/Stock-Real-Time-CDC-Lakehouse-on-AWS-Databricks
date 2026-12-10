"""merge_silver session wiring on Spark Connect (Serverless).

Regression test for the 2026-12-10 live Silver failure: on Databricks
Serverless (Spark Connect) ``merge_silver`` derived the session with
``batch_df.sql_ctx.sparkSession``, but a Connect DataFrame has no
``sql_ctx`` attribute — attribute access silently returns a ``Column``
instead of raising, so the first DDL call failed with
``TypeError: 'Column' object is not callable`` inside foreachBatch.
Callers must now pass the notebook session explicitly (``spark=``).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from asx_index.tables import SilverCandidate, _read_silver_accepted, merge_silver


class _FakeColumn:
    """Stand-in for a Spark Connect Column: not callable, and any
    attribute access returns another column (nested-field access)."""

    def __init__(self, name: str = ""):
        self._name = name

    def __getattr__(self, name: str):
        return _FakeColumn(f"{self._name}.{name}")

    def __call__(self, *args, **kwargs):
        raise TypeError("'Column' object is not callable")


class _FakeResult:
    def __init__(self, rows=None):
        self.rows = rows or []

    def collect(self):
        return self.rows


class _FakeDF:
    def createOrReplaceTempView(self, _name):
        return None


class FakeSpark:
    """Records SQL; answers SELECTs with no rows; accepts MERGEs."""

    def __init__(self):
        self.statements: list[str] = []

    def createDataFrame(self, rows, schema=None):
        return _FakeDF()

    def sql(self, query):
        self.statements.append(query)
        return _FakeResult([])


class _ConnectBatchDF:
    """Fake Bronze batch as Spark Connect sees it: no ``sql_ctx``
    attribute — any unknown attribute access returns a Column."""

    def __init__(self, rows):
        self._rows = rows

    def __getattr__(self, name: str):
        return _FakeColumn(name)

    def collect(self):
        return self._rows


def _payload(bar_ts: datetime, *, close: float = 9100.0) -> bytes:
    return json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": bar_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "open": 9100.0,
            "high": 9110.0,
            "low": 9090.0,
            "close": close,
            "volume": None,
        }
    ).encode()


def test_merge_silver_with_explicit_spark_on_connect_batch() -> None:
    spark = FakeSpark()
    bar_ts = datetime(2026, 12, 10, 1, 0, tzinfo=UTC)
    arrival = bar_ts + timedelta(minutes=10)
    batch = _ConnectBatchDF(
        [
            {
                "value": _payload(bar_ts),
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 7,
                "timestamp": arrival,
            }
        ]
    )
    counts = merge_silver(batch, "asx_dev", batch_id=1, spark=spark)
    assert counts["inserts"] == 1
    assert counts["quarantine"] == 0
    # DDL ran against the explicit session, not a derived Column.
    assert any(
        "CREATE SCHEMA IF NOT EXISTS asx_dev.ops" in s for s in spark.statements
    )
    assert any("MERGE INTO asx_dev.silver.asx_index_5m" in s for s in spark.statements)


def test_merge_silver_without_spark_fails_like_production() -> None:
    """Documents the live failure: without an explicit session the
    Connect batch's ``sql_ctx`` resolves to a Column, and the first
    DDL call raises exactly the production TypeError."""
    batch = _ConnectBatchDF([])
    with pytest.raises(TypeError, match="'Column' object is not callable"):
        merge_silver(batch, "asx_dev", batch_id=1)


def _candidate(bar_ts: datetime, *, symbol: str = "^AXJO") -> SilverCandidate:
    return SilverCandidate(
        symbol=symbol,
        bar_ts=bar_ts,
        open=9100.0,
        high=9110.0,
        low=9090.0,
        close=9100.0,
        volume=None,
        topic="asx_index_5m",
        partition=0,
        offset=1,
        kafka_timestamp=bar_ts,
    )


class _SelectFakeSpark(FakeSpark):
    """Answers every SELECT with the given rows."""

    def __init__(self, rows):
        super().__init__()
        self._rows = rows

    def sql(self, query):
        self.statements.append(query)
        return _FakeResult(list(self._rows))


def test_read_silver_accepted_uses_scalar_conditions_not_row_in() -> None:
    """Live failure 2026-12-10: the row-value IN
    ``(symbol, UNIX_TIMESTAMP(bar_ts)) IN (('^AXJO', ...), ...)`` was
    rejected with DATATYPE_MISMATCH — the two sides' structs have
    different field names. The lookup must compare scalars instead."""
    spark = _SelectFakeSpark([])
    t1 = datetime(2026, 12, 10, 1, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 10, 1, 5, tzinfo=UTC)
    accepted = _read_silver_accepted(
        spark, "asx_dev", [_candidate(t1), _candidate(t2), _candidate(t1)]
    )
    assert accepted == {}
    assert len(spark.statements) == 1
    sql = spark.statements[0]
    assert "IN (('" not in sql
    assert "symbol = '^AXJO' AND UNIX_TIMESTAMP(bar_ts) IN (" in sql
    # Duplicate bar deduped: each epoch appears exactly once.
    assert sql.count(str(int(t1.timestamp()))) == 1
    assert sql.count(str(int(t2.timestamp()))) == 1


def test_read_silver_accepted_groups_by_symbol_and_reads_rows() -> None:
    spark = _SelectFakeSpark(
        [
            {
                "symbol": "^AXJO",
                "bar_ts": datetime(2026, 12, 10, 1, 0),  # naive, as Spark returns
                "open": 9100.0,
                "high": 9110.0,
                "low": 9090.0,
                "close": 9100.0,
                "volume": None,
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 7,
                "kafka_timestamp": datetime(2026, 12, 10, 1, 10, tzinfo=UTC),
                "override_replay_id": None,
            }
        ]
    )
    t1 = datetime(2026, 12, 10, 1, 0, tzinfo=UTC)
    accepted = _read_silver_accepted(
        spark,
        "asx_dev",
        [_candidate(t1), _candidate(t1, symbol="^AXJO2")],
    )
    sql = spark.statements[0]
    assert "symbol = '^AXJO'" in sql
    assert " OR " in sql
    assert "symbol = '^AXJO2'" in sql
    assert len(accepted) == 1
    row = accepted[("^AXJO", t1)]
    assert row.offset == 7
    assert row.bar_ts.tzinfo is not None
