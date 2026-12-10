"""Gold daily Sydney-date SQL must be valid Spark SQL.

Regression test for the 2026-12-10 live Gold failure: the daily path
computed the Sydney trading date with PostgreSQL syntax
``CAST(bar_ts AT TIME ZONE 'Australia/Sydney' AS DATE)``, which the
Spark parser rejects with ``[PARSE_SYNTAX_ERROR] ... at or near 'AT'``.
The Spark equivalent is ``from_utc_timestamp(bar_ts,
'Australia/Sydney')`` — same instant, converted to Sydney wall time,
then cast to DATE. Local fakes never parsed the SQL, so this only
surfaced on real Spark.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

from asx_index.tables import _compute_daily_rows, gold_candidate_rows


class _FakeResult:
    def __init__(self, rows=None):
        self.rows = rows or []

    def collect(self):
        return self.rows


class FakeSpark:
    """Answers the DISTINCT-dates query with dates and every other
    query with one bar row; records all SQL."""

    def __init__(self):
        self.statements: list[str] = []

    def sql(self, query):
        self.statements.append(query)
        if "DISTINCT" in query:
            return _FakeResult(
                [{"symbol": "^AXJO", "trading_date": date(2026, 12, 10)}]
            )
        return _FakeResult(
            [
                {
                    "symbol": "^AXJO",
                    "bar_ts": datetime(2026, 12, 10, 1, 0, tzinfo=UTC),
                    "open": 9100.0,
                    "high": 9110.0,
                    "low": 9090.0,
                    "close": 9105.0,
                    "volume": 100,
                }
            ]
        )


def test_gold_daily_bootstrap_sql_has_no_at_time_zone() -> None:
    spark = FakeSpark()
    rows, bars_by_date = gold_candidate_rows(
        spark, "asx_dev", "gold_daily", 0, 2
    )
    assert rows, "bootstrap daily should produce a row for the date"
    assert ("^AXJO", date(2026, 12, 10)) in bars_by_date
    joined = "\n".join(spark.statements)
    assert "AT TIME ZONE" not in joined
    assert "from_utc_timestamp(bar_ts, 'Australia/Sydney')" in joined
    assert len(rows) == 1
    assert rows[0]["trading_date"] == date(2026, 12, 10)
    assert rows[0]["bar_count"] == 1


def test_compute_daily_rows_sql_has_no_at_time_zone() -> None:
    spark = FakeSpark()
    rows, _bars_by_date = _compute_daily_rows(
        spark, "asx_dev", {("^AXJO", date(2026, 12, 10))}
    )
    assert len(rows) == 1
    assert rows[0]["close"] == 9105.0
    joined = "\n".join(spark.statements)
    assert "AT TIME ZONE" not in joined
    assert "from_utc_timestamp(bar_ts, 'Australia/Sydney')" in joined
