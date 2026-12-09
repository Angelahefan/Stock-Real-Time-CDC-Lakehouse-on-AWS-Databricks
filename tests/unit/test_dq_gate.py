"""Gold publication gate tests (Phase 4, DQ6).

Prepare -> gate -> publish with a fake Spark session (no JVM needed):
the fake records every SQL statement and returns canned cursor /
Silver-version answers, so the ordering guarantees (FAIL/ERROR blocks
the target write, the published_at mark and the cursor advance; a
gate decision is bound to exactly one candidate) are testable here.
The real Delta MERGE behaviour is covered by the opt-in Databricks
integration test.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from asx_index.dq import DataQualityError
from asx_index.tables import (
    GoldCandidate,
    prepare_gold_candidate,
    publish_gold_candidate,
)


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


class _FakeDF:
    def __init__(self, spark, rows):
        self._spark = spark
        self._rows = rows

    def createOrReplaceTempView(self, name):
        self._spark.views[name] = self._rows


class FakeSpark:
    """Minimal Spark stand-in: records SQL, answers cursor/version."""

    def __init__(self, cursor=None, silver_version=10):
        self.statements: list[str] = []
        self.views: dict[str, list] = {}
        self.cursor = cursor
        self.silver_version = silver_version

    def createDataFrame(self, rows, schema=None):
        return _FakeDF(self, list(rows))

    def sql(self, query):
        self.statements.append(query)
        if "last_committed_version" in query:
            rows = (
                []
                if self.cursor is None
                else [_FakeRow({"last_committed_version": self.cursor})]
            )
            return _FakeQueryResult(rows)
        if "DESCRIBE HISTORY" in query:
            return _FakeQueryResult([_FakeRow({"version": self.silver_version})])
        return _FakeQueryResult([])

    def has(self, fragment: str) -> bool:
        return any(fragment in s for s in self.statements)


BAR_TS = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)


def _fact_rows(close: float = 8505.0) -> list[dict]:
    return [
        {
            "symbol": "^AXJO",
            "bar_ts": datetime(2026, 12, 7, 23, 0, tzinfo=UTC),
            "open": 8500.0, "high": 8510.0, "low": 8495.0,
            "close": close, "volume": 123456,
        },
        {
            "symbol": "^AXJO",
            "bar_ts": datetime(2026, 12, 7, 23, 5, tzinfo=UTC),
            "open": 8500.0, "high": 8510.0, "low": 8495.0,
            "close": close, "volume": 123456,
        },
    ]


def test_prepare_and_publish_pass_writes_marks_and_advances() -> None:
    spark = FakeSpark(cursor=None, silver_version=10)
    candidate = prepare_gold_candidate(
        spark, "asx_dev", "gold_fact", 0, 10, _fact_rows()
    )
    assert candidate.gate_status == "PASS"
    assert candidate.gate_id is not None
    # The gate decision is persisted (published_at NULL at this point).
    assert spark.has("MERGE INTO asx_dev.ops.dq_gate_results")
    assert "dq_gate_batch" in spark.views
    gate_row = spark.views["dq_gate_batch"][0]
    assert gate_row["gate_id"] == candidate.gate_id
    assert gate_row["status"] == "PASS"
    assert gate_row["published_at"] is None

    calls: list[str] = []
    publish_gold_candidate(
        spark, "asx_dev", candidate, lambda: calls.append("write")
    )
    assert calls == ["write"]
    assert spark.has("UPDATE asx_dev.ops.dq_gate_results")
    assert spark.has("SET published_at")
    assert spark.has("MERGE INTO asx_dev.ops.watermarks")


def test_publish_blocks_on_fail_gate() -> None:
    spark = FakeSpark(cursor=5, silver_version=10)
    rows = _fact_rows() + [_fact_rows()[0]]  # duplicate business key
    candidate = prepare_gold_candidate(
        spark, "asx_dev", "gold_fact", 6, 10, rows
    )
    assert candidate.gate_status == "FAIL"
    # The FAIL decision is recorded, but nothing is published.
    assert spark.has("MERGE INTO asx_dev.ops.dq_gate_results")

    calls: list[str] = []
    with pytest.raises(DataQualityError, match="FAIL"):
        publish_gold_candidate(
            spark, "asx_dev", candidate, lambda: calls.append("write")
        )
    assert calls == []
    assert not spark.has("SET published_at")
    assert not spark.has("MERGE INTO asx_dev.ops.watermarks")


def test_publish_blocks_on_error_gate() -> None:
    spark = FakeSpark(cursor=None, silver_version=10)
    candidate = prepare_gold_candidate(
        spark, "asx_dev", "gold_nope", 0, 10, _fact_rows()
    )
    assert candidate.gate_status == "ERROR"
    calls: list[str] = []
    with pytest.raises(DataQualityError, match="ERROR"):
        publish_gold_candidate(
            spark, "asx_dev", candidate, lambda: calls.append("write")
        )
    assert calls == []


def test_old_pass_cannot_authorize_a_new_candidate() -> None:
    spark = FakeSpark(cursor=None, silver_version=10)
    first = prepare_gold_candidate(
        spark, "asx_dev", "gold_fact", 0, 10, _fact_rows(close=8505.0)
    )
    assert first.gate_status == "PASS"
    # A different candidate over the same version range gets its own
    # gate id — the old PASS does not transfer.
    second = prepare_gold_candidate(
        spark, "asx_dev", "gold_fact", 0, 10, _fact_rows(close=8600.0)
    )
    assert second.gate_id != first.gate_id

    # Tamper: attach the first candidate's PASS decision to the second
    # candidate's rows. Publish must refuse.
    tampered = GoldCandidate(
        consumer="gold_fact",
        version_start=0,
        version_end=10,
        rows=_fact_rows(close=8600.0),
        fingerprint=second.fingerprint,
        decision=first.decision,
    )
    calls: list[str] = []
    with pytest.raises(DataQualityError, match="does not match"):
        publish_gold_candidate(
            spark, "asx_dev", tampered, lambda: calls.append("write")
        )
    assert calls == []


def test_publish_without_a_gate_raises() -> None:
    spark = FakeSpark()
    candidate = GoldCandidate(
        consumer="gold_fact",
        version_start=0,
        version_end=10,
        rows=_fact_rows(),
        fingerprint="abc",
        decision=None,
    )
    with pytest.raises(DataQualityError, match="never gated"):
        publish_gold_candidate(spark, "asx_dev", candidate, lambda: None)


def test_gate_ids_are_bound_to_the_exact_version_range() -> None:
    spark = FakeSpark(cursor=None, silver_version=10)
    rows = _fact_rows()
    early = prepare_gold_candidate(spark, "asx_dev", "gold_fact", 0, 5, rows)
    late = prepare_gold_candidate(spark, "asx_dev", "gold_fact", 6, 10, rows)
    assert early.gate_id != late.gate_id
    assert early.decision is not None and late.decision is not None
    assert early.decision.version_start == 0
    assert late.decision.version_start == 6
