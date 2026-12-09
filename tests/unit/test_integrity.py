"""Phase 6 (M4): Kafka/Silver/CDF integrity checks orchestration.

Tests ``ops.pipeline_integrity_checks.run_integrity_checks`` with a
fake Spark that answers canned queries: offset continuity (pass and
gap), business-key uniqueness, per-consumer CDF stall detection (no
false alarm when caught up), and Gold correction completeness for a
recently COMPLETED work item, recomputed with the shared Phase 3
functions. Passing and failing results are both persisted.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ops"))

import pipeline_integrity_checks

NOW = datetime(2026, 12, 8, 5, 30, tzinfo=UTC)  # 16:30 AEDT
BAR = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)  # 10:00 AEDT


class _FakeRow(dict):
    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)


class _FakeDF:
    def __init__(self, rows, schema=None):
        self.rows = rows
        self.schema = schema

    def createOrReplaceTempView(self, name: str) -> None:
        pass


class _FakeQueryResult:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


def _bar_row(minutes: int, close: float) -> dict:
    ts = BAR + timedelta(minutes=minutes)
    return {
        "symbol": "^AXJO",
        "bar_ts": ts,
        "open": 9100.0,
        "high": 9100.0 + minutes / 5 + 5,
        "low": 9099.0,
        "close": close,
        "volume": 0,
    }


class _IntegrityFakeSpark:
    """Answers the integrity entrypoint's reads from canned data."""

    def __init__(
        self,
        *,
        offsets=(41, 42, 43),
        duplicate_keys=(),
        cursors=None,
        progress=None,
        silver_version=7,
        completed_items=(),
        fact_close=9100.0,
    ) -> None:
        self.offsets = offsets
        self.duplicate_keys = duplicate_keys
        self.cursors = cursors or {
            "gold_fact": 7,
            "gold_daily": 7,
            "gold_ma": 7,
        }
        self.progress = progress or {
            "gold_fact": NOW - timedelta(minutes=5),
            "gold_daily": NOW - timedelta(minutes=5),
            "gold_ma": NOW - timedelta(minutes=5),
        }
        self.silver_version = silver_version
        self.completed_items = completed_items
        self.fact_close = fact_close
        self.sql_calls: list[str] = []
        self.dataframes: list[_FakeDF] = []
        self.written_results: list[dict] = []

    def createDataFrame(self, rows, schema=None):
        df = _FakeDF(list(rows), schema)
        self.dataframes.append(df)
        return df

    def sql(self, query: str):
        self.sql_calls.append(query)
        if "MERGE INTO asx_dev.ops.integrity_results" in query:
            for df in self.dataframes[-1:]:
                self.written_results.extend(dict(r) for r in df.rows)
            return _FakeQueryResult([])
        # Alert dedup reads must be answered before the table-data
        # branches below: a dedup key can name a Gold table (e.g.
        # "DUPLICATE_BUSINESS_KEY:gold.fact_asx_index_5m") and the
        # substring match would otherwise return a data row, which
        # raise_alert then misreads as an alert row.
        if "FROM asx_dev.ops.alerts" in query and "WHERE dedup_key" in query:
            return _FakeQueryResult([])
        if "MERGE INTO asx_dev.ops.alerts" in query:
            return _FakeQueryResult([])
        if "FROM asx_dev.bronze.kafka_asx_index" in query:
            return _FakeQueryResult(
                [
                    _FakeRow({"partition": 0, "offset": o})
                    for o in self.offsets
                ]
            )
        if "HAVING COUNT(*) > 1" in query:
            return _FakeQueryResult(
                [_FakeRow(dict(k)) for k in self.duplicate_keys]
            )
        if "last_committed_version" in query:
            consumer = query.split("consumer_name = '")[1].split("'")[0]
            cursor = self.cursors.get(consumer)
            if cursor is None:
                return _FakeQueryResult([])
            return _FakeQueryResult(
                [_FakeRow({"last_committed_version": cursor})]
            )
        if "MAX(updated_at)" in query:
            consumer = query.split("consumer_name = '")[1].split("'")[0]
            return _FakeQueryResult(
                [_FakeRow({"last_progress": self.progress.get(consumer)})]
            )
        if query.strip().startswith("DESCRIBE HISTORY"):
            return _FakeQueryResult(
                [_FakeRow({"version": self.silver_version})]
            )
        if "historical_work_items" in query and "COMPLETED" in query:
            return _FakeQueryResult(
                [_FakeRow(dict(item)) for item in self.completed_items]
            )
        if "silver.asx_index_5m" in query and "ORDER BY bar_ts DESC" in query:
            return _FakeQueryResult([])  # no history bars before 10:00
        if "silver.asx_index_5m" in query and "ORDER BY bar_ts" in query:
            return _FakeQueryResult(
                [
                    _FakeRow(_bar_row(0, 9100.0)),
                    _FakeRow(_bar_row(5, 9101.0)),
                    _FakeRow(_bar_row(10, 9102.0)),
                ]
            )
        if "gold.fact_asx_index_5m" in query:
            return _FakeQueryResult(
                [_FakeRow({"bar_ts": BAR, "close": self.fact_close})]
            )
        if "gold.agg_daily_asx_index" in query:
            return _FakeQueryResult(
                [
                    _FakeRow(
                        {
                            "trading_date": BAR.date(),
                            "open": 9100.0,
                            "high": 9107.0,
                            "low": 9099.0,
                            "close": 9102.0,
                            "volume": 0,
                            "volume_data_complete": True,
                        }
                    )
                ]
            )
        if "gold.agg_asx_index_5m_ma" in query:
            return _FakeQueryResult(
                [
                    _FakeRow(
                        {"bar_ts": BAR + timedelta(minutes=m), "ma5": None, "ma20": None}
                    )
                    for m in (0, 5, 10)
                ]
            )
        return _FakeQueryResult([])


def _by_check(results: list[dict], prefix: str) -> list[dict]:
    return [r for r in results if prefix in r["check_id"]]


def test_all_checks_pass_and_results_persisted() -> None:
    spark = _IntegrityFakeSpark()
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    assert all(r["status"] == "PASS" for r in results)
    assert len(results) == 1 + 3 + 3  # offsets + uniqueness + CDF
    assert len(spark.written_results) == len(results)
    assert any("MERGE INTO asx_dev.ops.integrity_results" in q for q in spark.sql_calls)
    # The run itself is logged to pipeline_runs.
    assert any("MERGE INTO asx_dev.ops.pipeline_runs" in q for q in spark.sql_calls)


def test_offset_gap_fails_and_raises_alert() -> None:
    spark = _IntegrityFakeSpark(offsets=(41, 43))
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    offsets = _by_check(results, "kafka-offsets")
    assert len(offsets) == 1
    assert offsets[0]["status"] == "FAIL"
    assert offsets[0]["missing_offsets"] == 1
    # A deduped KAFKA_OFFSET_GAP alert row was written.
    assert any("MERGE INTO asx_dev.ops.alerts" in q for q in spark.sql_calls)


def test_duplicate_business_key_fails() -> None:
    spark = _IntegrityFakeSpark(
        duplicate_keys=[{"symbol": "^AXJO", "bar_ts": BAR}]
    )
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    silver = _by_check(results, "silver-unique")
    assert silver[0]["status"] == "FAIL"
    assert silver[0]["duplicate_business_keys"] == 1


def test_cdf_stalled_consumer_fails_caught_up_passes() -> None:
    spark = _IntegrityFakeSpark(
        cursors={"gold_fact": 7, "gold_daily": 7, "gold_ma": 5},
        progress={
            "gold_fact": NOW - timedelta(minutes=5),
            "gold_daily": NOW - timedelta(minutes=5),
            "gold_ma": NOW - timedelta(minutes=61),
        },
    )
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    cdf = {r["check_id"]: r for r in results if "cdf-" in r["check_id"]}
    assert cdf["integrity:cdf-gold_fact:20261208T0530"]["status"] == "PASS"
    assert cdf["integrity:cdf-gold_ma:20261208T0530"]["status"] == "FAIL"


def test_cdf_bootstrap_consumer_is_not_applicable_not_a_stall() -> None:
    spark = _IntegrityFakeSpark(
        cursors={"gold_fact": 7, "gold_daily": 7, "gold_ma": None}
    )
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    ma = _by_check(results, "cdf-gold_ma")
    assert ma[0]["status"] == "NOT_APPLICABLE"


def test_correction_complete_passes_with_shared_recompute() -> None:
    spark = _IntegrityFakeSpark(
        completed_items=[
            {"work_item_id": "hwi-1", "bar_ts": BAR, "replay_run_id": "bf-1"}
        ]
    )
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    correction = _by_check(results, "correction-")
    assert len(correction) == 1
    assert correction[0]["status"] == "PASS"


def test_correction_incomplete_when_fact_is_stale() -> None:
    spark = _IntegrityFakeSpark(
        completed_items=[
            {"work_item_id": "hwi-1", "bar_ts": BAR, "replay_run_id": "bf-1"}
        ],
        fact_close=9090.0,  # Gold fact still holds the old close
    )
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    correction = _by_check(results, "correction-")
    assert correction[0]["status"] == "FAIL"
    assert "fact" in (correction[0]["details"] or "")
    assert any("MERGE INTO asx_dev.ops.alerts" in q for q in spark.sql_calls)


def test_fully_published_version_requires_all_consumers() -> None:
    from asx_index.tables import fully_published_version

    assert fully_published_version(
        {"gold_fact": 7, "gold_daily": 6, "gold_ma": 7}
    ) == 6
    assert fully_published_version(
        {"gold_fact": 7, "gold_daily": None, "gold_ma": 7}
    ) == "NOT_READY"


def test_main_exit_codes(monkeypatch) -> None:
    spark = _IntegrityFakeSpark()
    monkeypatch.setattr(
        pipeline_integrity_checks, "_get_spark", lambda: spark
    )
    assert pipeline_integrity_checks.main(["--catalog", "asx_dev"]) == 0
    assert pipeline_integrity_checks.main(["--stall-minutes", "0"]) == 2
    gapped = _IntegrityFakeSpark(offsets=(41, 43))
    monkeypatch.setattr(
        pipeline_integrity_checks, "_get_spark", lambda: gapped
    )
    assert pipeline_integrity_checks.main(["--catalog", "asx_dev"]) == 1
