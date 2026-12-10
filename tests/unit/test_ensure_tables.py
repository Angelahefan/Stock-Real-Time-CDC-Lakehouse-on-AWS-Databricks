"""Unit tests for ensure_tables (Bronze/Silver/Gold DDL).

Regression test for the 2026-12-10 live Bronze failure: the Silver
``override_replay_id`` migration used ``ALTER TABLE ... ADD COLUMN IF
NOT EXISTS ...``, which the Spark SQL parser on the Databricks runtime
rejects with ``[PARSE_SYNTAX_ERROR] Syntax error at or near 'EXISTS'``.
``ensure_tables`` now checks the schema (DESCRIBE) first and issues a
plain ``ADD COLUMN`` only when the column is missing.
"""

from asx_index.tables import ensure_tables


class _FakeResult:
    def __init__(self, rows=None):
        self.rows = rows or []

    def collect(self):
        return self.rows


class FakeSpark:
    """Records every SQL statement; DESCRIBE returns the given columns."""

    def __init__(self, columns):
        self.columns = list(columns)
        self.statements = []

    def sql(self, query):
        self.statements.append(query)
        if query.strip().upper().startswith("DESCRIBE"):
            return _FakeResult([{"col_name": c} for c in self.columns])
        return _FakeResult()


_SILVER_COLS = [
    "symbol",
    "bar_ts",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "ingested_at",
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
    "fingerprint",
]


def test_ensure_tables_adds_override_column_when_missing():
    spark = FakeSpark(columns=_SILVER_COLS)
    ensure_tables(spark, "asx_dev")
    alters = [s for s in spark.statements if "ADD COLUMN" in s]
    assert len(alters) == 1
    assert "override_replay_id" in alters[0]
    assert "IF NOT EXISTS" not in alters[0]


def test_ensure_tables_skips_alter_when_column_present():
    spark = FakeSpark(columns=_SILVER_COLS + ["override_replay_id"])
    ensure_tables(spark, "asx_dev")
    assert not any("ADD COLUMN" in s for s in spark.statements)


def test_ensure_tables_still_creates_bronze_and_silver():
    spark = FakeSpark(columns=_SILVER_COLS)
    ensure_tables(spark, "asx_dev")
    joined = "\n".join(spark.statements)
    assert "CREATE TABLE IF NOT EXISTS asx_dev.bronze.kafka_asx_index" in joined
    assert "CREATE TABLE IF NOT EXISTS asx_dev.silver.asx_index_5m" in joined
