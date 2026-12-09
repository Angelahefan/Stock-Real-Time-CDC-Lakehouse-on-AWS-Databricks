"""Quarantine review entrypoint tests (Phase 4, DQ7; audit fix H1).

Calls quarantine_review.main with a fake Spark (records SQL, answers
canned queries — the same style as the FakeSpark gate tests in
test_dq_gate.py). Covers a NEW quarantine row whose payload parses
as a valid bar: before the H1 fix, main crashed with TypeError
because it passed ``reprocess_approved=`` to
``revalidate_quarantine_record``, which only accepts
``approved_override``.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ops"))

import quarantine_review


class _FakeRow(dict):
    """A row supporting both [0] and ["column"] access."""

    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)


class _FakeQueryResult:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class _FakeSQLContext:
    def __init__(self, spark):
        self.sparkSession = spark


class _FakeDF:
    def __init__(self, spark, rows, schema=None):
        self._spark = spark
        if schema is not None:
            self._rows = [
                dict(zip(schema, r)) if not isinstance(r, dict) else r
                for r in rows
            ]
        else:
            self._rows = list(rows)
        self.sql_ctx = _FakeSQLContext(spark)

    def collect(self):
        return self._rows

    def createOrReplaceTempView(self, name):
        self._spark.views[name] = self._rows


class FakeSpark:
    """Minimal Spark stand-in for the review tool: records SQL."""

    def __init__(self, quarantine_rows):
        self.statements: list[str] = []
        self.views: dict[str, list] = {}
        self.quarantine_rows = quarantine_rows

    def createDataFrame(self, rows, schema=None):
        return _FakeDF(self, rows, schema)

    def sql(self, query):
        self.statements.append(query)
        if "SELECT status FROM" in query:
            return _FakeQueryResult([_FakeRow({"status": "NEW"})])
        if "status = 'NEW'" in query:
            return _FakeQueryResult(self.quarantine_rows)
        return _FakeQueryResult([])

    def has(self, fragment: str) -> bool:
        return any(fragment in s for s in self.statements)


BAR_TS = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)


def _new_row() -> dict:
    """One NEW quarantine row whose payload is a valid recent bar."""
    payload = json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": "2026-12-07T23:00:00Z",
            "open": 8500.0,
            "high": 8510.0,
            "low": 8495.0,
            "close": 8505.0,
            "volume": 123456,
        }
    ).encode("utf-8")
    return {
        "quarantine_id": "q-test-1",
        "topic": "asx_index_5m",
        "partition": 0,
        "offset": 7,
        "raw_value": payload,
        "failed_rules": ["required_fields"],
        "error_details": "test row",
        "detected_at": datetime(2026, 12, 7, 23, 2, tzinfo=UTC),
    }


def test_valid_new_row_is_reprocessed(monkeypatch) -> None:
    spark = FakeSpark([_FakeRow(_new_row())])
    monkeypatch.setattr(quarantine_review, "_get_spark", lambda: spark)
    assert quarantine_review.main(["--catalog", "asx_dev"]) == 0
    # The valid bar reached Silver and the row was closed as reprocessed.
    assert spark.has("MERGE INTO asx_dev.silver.asx_index_5m")
    assert spark.has("MERGE INTO asx_dev.ops.dq_results")
    assert spark.has("status = 'REPROCESSED'")


def test_dry_run_changes_nothing(monkeypatch) -> None:
    spark = FakeSpark([_FakeRow(_new_row())])
    monkeypatch.setattr(quarantine_review, "_get_spark", lambda: spark)
    assert quarantine_review.main(["--catalog", "asx_dev", "--dry-run"]) == 0
    assert not spark.has("MERGE INTO")
    assert not spark.has("UPDATE asx_dev.ops.quarantine")
