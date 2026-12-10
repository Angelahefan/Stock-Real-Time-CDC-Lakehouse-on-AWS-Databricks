"""Phase 6 audit fixes (H1, M1–M4, L3, L6, L8, L9).

Tests the fixes with a fake Spark that can return NAIVE datetimes,
exactly like real PySpark ``collect()`` does on Databricks:

- H1: freshness FRESH (not ERROR) with naive timestamps, a
  complete-session EOD OK with naive bar_ts, work-item coverage
  recognised from naive bar_ts, and a second alert for the same
  dedup key succeeding when the stored last_seen_at is naive.
- M1: the monitoring aggregation step persists lateness/backlog
  metrics and every one of the 13 catalog alert types is reachable
  from an entrypoint (freshness / integrity / recon).
- M2: the corrected 2027 ASX calendar (Australia Day, ANZAC Day
  open, Boxing Day substitute).
- M3: the MA publication-window grace for correction checks, and
  the gold_ma consumer job in resources/asx_index.jobs.yml.
- M4 (partial) + L6: spark_python_task for the monitoring CLIs and
  the narrowed 10-15 monitoring cron.
- L3: raise_alert SQL-escapes a dedup key containing a quote.
- L8: a future --date is rejected. L9: a bad --partitions exits 2.
"""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ops"))

import freshness_checks
import pipeline_integrity_checks
import recon_eod

from asx_index.errors import PipelineError
from asx_index.monitoring import (
    ALERT_TYPES,
    backlog_summary,
    expected_session_slots,
    session_kind,
)

TUE = date(2026, 12, 8)
NOW = datetime(2026, 12, 8, 5, 35, tzinfo=UTC)  # 16:35 AEDT, after close
BAR = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)  # 10:00 AEDT
DAY_START = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)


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


def _maybe_naive(value, naive: bool):
    if naive and isinstance(value, datetime):
        return value.replace(tzinfo=None)
    return value


def _row(data: dict, naive: bool) -> _FakeRow:
    return _FakeRow({k: _maybe_naive(v, naive) for k, v in data.items()})


class _AuditFakeSpark:
    """Fake Spark with an in-memory alerts table and optional naive
    datetimes (``naive=True`` mimics real PySpark collect())."""

    def __init__(
        self,
        *,
        naive: bool = False,
        silver_last_event=None,
        silver_last_ingested=None,
        gold_last_event=None,
        gold_last_published=None,
        silver_error: bool = False,
        silver_bars=(),
        work_items=(),
        gold_fact=(),
        gold_ma=(),
        daily_present: bool = True,
        offsets=(41, 42, 43),
        duplicate_keys=(),
        cursors=None,
        progress=None,
        silver_version: int = 7,
        completed_items=(),
        fact_close: float = 9100.0,
        gate_failures=(),
        conflicts=(),
        silver_provenance=(),
        silver_day_rows=None,
        ma_rows=None,
    ) -> None:
        self.naive = naive
        self.silver_last_event = silver_last_event
        self.silver_last_ingested = silver_last_ingested
        self.gold_last_event = gold_last_event
        self.gold_last_published = gold_last_published
        self.silver_error = silver_error
        self.silver_bars = silver_bars
        self.work_items = work_items
        self.gold_fact = gold_fact
        self.gold_ma = gold_ma
        self.daily_present = daily_present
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
        self.gate_failures = gate_failures
        self.conflicts = conflicts
        self.silver_provenance = silver_provenance
        self.silver_day_rows = silver_day_rows
        self.ma_rows = ma_rows
        self.sql_calls: list[str] = []
        self.dataframes: list[_FakeDF] = []
        self.alerts: list[dict] = []
        self.metric_rows: list[dict] = []
        self.freshness_rows: list[dict] = []
        self.integrity_rows: list[dict] = []
        self.recon_rows: list[dict] = []

    def _rows(self, items) -> list[_FakeRow]:
        return [_row(dict(item), self.naive) for item in items]

    def createDataFrame(self, rows, schema=None):
        df = _FakeDF(list(rows), schema)
        self.dataframes.append(df)
        return df

    def sql(self, query: str):
        self.sql_calls.append(query)
        if "MERGE INTO asx_dev.ops.freshness_results" in query:
            for df in self.dataframes[-1:]:
                self.freshness_rows.extend(dict(r) for r in df.rows)
            return _FakeQueryResult([])
        if "MERGE INTO asx_dev.ops.integrity_results" in query:
            for df in self.dataframes[-1:]:
                self.integrity_rows.extend(dict(r) for r in df.rows)
            return _FakeQueryResult([])
        if "MERGE INTO asx_dev.ops.reconciliation_results" in query:
            for df in self.dataframes[-1:]:
                self.recon_rows.extend(dict(r) for r in df.rows)
            return _FakeQueryResult([])
        if "MERGE INTO asx_dev.ops.monitoring_metrics" in query:
            for df in self.dataframes[-1:]:
                self.metric_rows.extend(dict(r) for r in df.rows)
            return _FakeQueryResult([])
        if "MERGE INTO asx_dev.ops.pipeline_runs" in query:
            return _FakeQueryResult([])
        # Alert dedup reads first: a dedup key can name a Gold table
        # and must not fall through to a table-data branch.
        if "FROM asx_dev.ops.alerts" in query and "WHERE dedup_key" in query:
            key = query.split("dedup_key = '")[1].split("'")[0]
            rows = [
                _row(a, self.naive)
                for a in self.alerts
                if a["dedup_key"] == key and a["status"] == "OPEN"
            ]
            return _FakeQueryResult(rows)
        if query.strip().startswith("UPDATE asx_dev.ops.alerts"):
            alert_id = query.split("alert_id = '")[1].split("'")[0]
            stamp = query.split("TIMESTAMP\n")[1].split("'")[1]
            seen = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S")
            if not self.naive:
                seen = seen.replace(tzinfo=UTC)
            for alert in self.alerts:
                if alert["alert_id"] == alert_id:
                    alert["occurrence_count"] += 1
                    alert["last_seen_at"] = seen
            return _FakeQueryResult([])
        if "MERGE INTO asx_dev.ops.alerts" in query:
            for df in self.dataframes[-1:]:
                for row in df.rows:
                    stored = {
                        k: _maybe_naive(v, self.naive)
                        for k, v in dict(row).items()
                    }
                    self.alerts.append(stored)
            return _FakeQueryResult([])
        if query.strip().startswith("CREATE"):
            return _FakeQueryResult([])
        if "MAX(bar_ts)" in query and "silver.asx_index_5m" in query:
            if self.silver_error:
                raise RuntimeError("silver read failed")
            return _FakeQueryResult(
                [
                    _row(
                        {
                            "last_event": self.silver_last_event,
                            "last_ingested": self.silver_last_ingested,
                        },
                        self.naive,
                    )
                ]
            )
        if "MAX(bar_ts)" in query and "gold.fact_asx_index_5m" in query:
            return _FakeQueryResult(
                [_row({"last_event": self.gold_last_event}, self.naive)]
            )
        if "MAX(updated_at)" in query:
            consumer = query.split("consumer_name = '")[1].split("'")[0]
            value = self.progress.get(consumer, self.gold_last_published)
            return _FakeQueryResult(
                [
                    _row(
                        {
                            "last_progress": value,
                            "last_published": value,
                        },
                        self.naive,
                    )
                ]
            )
        if "SELECT DISTINCT bar_ts" in query:
            return _FakeQueryResult(
                [_row({"bar_ts": ts}, self.naive) for ts in self.silver_bars]
            )
        if "historical_work_items" in query and "COMPLETED" in query:
            return _FakeQueryResult(self._rows(self.completed_items))
        if "historical_work_items" in query:
            return _FakeQueryResult(self._rows(self.work_items))
        # Uniqueness (GROUP BY ... HAVING) before the table-data
        # branches below: those queries name the same tables.
        if "HAVING COUNT(*) > 1" in query:
            return _FakeQueryResult(
                [_row(dict(k), self.naive) for k in self.duplicate_keys]
            )
        if "gold.fact_asx_index_5m" in query and "WHERE bar_ts =" in query:
            return _FakeQueryResult(
                [_row({"bar_ts": BAR, "close": self.fact_close}, self.naive)]
            )
        if "gold.fact_asx_index_5m" in query:
            return _FakeQueryResult(
                [_row({"bar_ts": ts}, self.naive) for ts in self.gold_fact]
            )
        if "gold.agg_asx_index_5m_ma" in query and "WHERE bar_ts IN" in query:
            return _FakeQueryResult(
                [_row({"bar_ts": ts}, self.naive) for ts in self.gold_ma]
            )
        if "gold.agg_asx_index_5m_ma" in query:
            rows = self.ma_rows if self.ma_rows is not None else []
            return _FakeQueryResult(self._rows(rows))
        if "gold.agg_daily_asx_index" in query:
            if not self.daily_present:
                return _FakeQueryResult([])
            return _FakeQueryResult(
                [
                    _row(
                        {
                            "trading_date": BAR.date(),
                            "open": 9100.0,
                            "high": 9107.0,
                            "low": 9099.0,
                            "close": 9102.0,
                            "volume": 0,
                            "volume_data_complete": True,
                        },
                        self.naive,
                    )
                ]
            )
        if "FROM asx_dev.bronze.kafka_asx_index" in query:
            return _FakeQueryResult(
                [_row({"partition": 0, "offset": o}, self.naive) for o in self.offsets]
            )
        if "last_committed_version" in query:
            consumer = query.split("consumer_name = '")[1].split("'")[0]
            cursor = self.cursors.get(consumer)
            if cursor is None:
                return _FakeQueryResult([])
            return _FakeQueryResult(
                [_row({"last_committed_version": cursor}, self.naive)]
            )
        if query.strip().startswith("DESCRIBE HISTORY"):
            return _FakeQueryResult(
                [_row({"version": self.silver_version}, self.naive)]
            )
        if "silver.asx_index_5m" in query and "ORDER BY bar_ts DESC" in query:
            return _FakeQueryResult([])
        if "silver.asx_index_5m" in query and "ORDER BY bar_ts" in query:
            return _FakeQueryResult(self._rows(self.silver_day_rows or []))
        if "SELECT symbol, bar_ts, ingested_at" in query:
            return _FakeQueryResult(self._rows(self.silver_provenance))
        if "dq_gate_results" in query:
            return _FakeQueryResult(self._rows(self.gate_failures))
        if "FROM asx_dev.ops.quarantine" in query:
            return _FakeQueryResult(self._rows(self.conflicts))
        return _FakeQueryResult([])


def _freshness_slas():
    from asx_index.monitoring import FreshnessSla

    return FreshnessSla(
        dataset_sla_minutes={
            "silver_asx_index_5m": 5,
            "gold_fact_asx_index_5m": 120,
        },
        source_grace_minutes=5,
    )


def _alert_types(spark: _AuditFakeSpark) -> set[str]:
    return {a["alert_type"] for a in spark.alerts}


# ---------------------------------------------------------------------------
# H1: naive datetimes at the Spark-read boundary
# ---------------------------------------------------------------------------


def test_freshness_fresh_with_naive_spark_timestamps() -> None:
    # Real Spark returns naive datetimes; the old code compared them
    # against aware ``now`` and recorded ERROR for every dataset.
    spark = _AuditFakeSpark(
        naive=True,
        silver_last_event=datetime(2026, 12, 8, 0, 55),
        silver_last_ingested=datetime(2026, 12, 8, 1, 1),
        gold_last_event=datetime(2026, 12, 8, 0, 55),
        gold_last_published=datetime(2026, 12, 8, 1, 1),
    )
    results = freshness_checks.run_freshness_checks(
        spark,
        "asx_dev",
        _freshness_slas(),
        ["silver_asx_index_5m", "gold_fact_asx_index_5m"],
        now=datetime(2026, 12, 8, 1, 5, tzinfo=UTC),  # 12:05 AEDT
    )
    assert [r["status"] for r in results] == ["FRESH", "FRESH"]
    assert spark.alerts == []


def test_eod_complete_session_ok_with_naive_bar_ts() -> None:
    # The old code never matched a naive bar_ts against the aware
    # expected slots, so every session reported GAP with all 72 missing.
    spark = _AuditFakeSpark(
        naive=True, silver_bars=expected_session_slots(TUE)
    )
    result = recon_eod.run_reconciliation(
        spark, "asx_dev", TUE, now=NOW
    )
    assert result["status"] == "OK"
    assert result["expected_count"] == 72
    assert result["actual_distinct_count"] == 72


def test_eod_work_item_coverage_recognised_with_naive_bar_ts() -> None:
    expected = expected_session_slots(TUE)
    missing = expected[-2:]
    spark = _AuditFakeSpark(
        naive=True,
        silver_bars=expected[:-2],
        work_items=[
            {
                "work_item_id": "hwi-1",
                "bar_ts": ts,
                "status": "PENDING",
            }
            for ts in missing
        ],
    )
    calls: list = []
    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_work_items_fn=None,  # live reader, naive rows from Spark
        backfill_fn=lambda p: calls.append(p) or {"replay_id": p.replay_id},
        now=NOW,
    )
    assert result["status"] == "GAP"
    assert calls == []  # both missing bars already covered: no replay


def test_second_alert_same_dedup_key_with_naive_last_seen() -> None:
    # The stored last_seen_at comes back naive from Spark; the old
    # code subtracted it from aware ``now`` and crashed with
    # TypeError on the second alert for the same dedup key.
    from asx_index.ops import raise_alert

    spark = _AuditFakeSpark(naive=True)
    now = datetime(2026, 12, 8, 1, 0, tzinfo=UTC)
    first = raise_alert(
        spark, "asx_dev", "SILVER_STALE", "silver stale",
        entity="silver.asx_index_5m", now=now,
    )
    assert first["deduplicated"] is False
    assert spark.alerts[0]["last_seen_at"].tzinfo is None  # stored naive
    second = raise_alert(
        spark, "asx_dev", "SILVER_STALE", "silver still stale",
        entity="silver.asx_index_5m", now=now + timedelta(hours=2),
    )
    assert second["deduplicated"] is True
    assert second["occurrence_count"] == 2
    assert second["alert_id"] == first["alert_id"]
    assert len(spark.alerts) == 1


def test_backlog_summary_with_naive_detected_at() -> None:
    now = datetime(2026, 12, 9, 1, 0, tzinfo=UTC)
    summary = backlog_summary(
        [
            {
                "work_item_id": "wi-1",
                "status": "PENDING",
                "detected_at": datetime(2026, 12, 8, 20, 0),  # naive
            }
        ],
        now,
    )
    assert summary.open_count == 1
    assert summary.oldest_pending_age_minutes == pytest.approx(300.0)


def test_integrity_cdf_progress_with_naive_last_progress() -> None:
    spark = _AuditFakeSpark(naive=True)
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    assert all(r["status"] == "PASS" for r in results)
    assert not [r for r in results if r["status"] == "ERROR"]


# ---------------------------------------------------------------------------
# M2: corrected 2027 ASX calendar
# ---------------------------------------------------------------------------


def test_2027_calendar_australia_day_closed_anzac_open_boxing_substitute() -> None:
    assert date(2027, 1, 26).weekday() == 1  # Tuesday
    assert session_kind(date(2027, 1, 26)) == "closed"  # Australia Day
    assert date(2027, 4, 26).weekday() == 0  # Monday
    assert session_kind(date(2027, 4, 26)) == "full"  # ANZAC observed: OPEN
    assert date(2027, 12, 28).weekday() == 1  # Tuesday
    assert session_kind(date(2027, 12, 28)) == "closed"  # Boxing Day substitute
    # Christmas Day substitute (Sat 25 Dec -> Mon 27 Dec) still closed.
    assert session_kind(date(2027, 12, 27)) == "closed"
    # 2026 calendar unchanged (verified correct).
    assert session_kind(date(2026, 1, 26)) == "closed"
    assert session_kind(date(2026, 12, 28)) == "closed"


# ---------------------------------------------------------------------------
# M1: monitoring aggregation is wired; every alert type is reachable
# ---------------------------------------------------------------------------


def test_aggregation_persists_metrics_and_backlog_alert_fires() -> None:
    spark = _AuditFakeSpark(
        naive=False,
        silver_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        silver_last_ingested=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
        gold_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        gold_last_published=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
        work_items=[
            {
                "work_item_id": "wi-old",
                "bar_ts": datetime(2026, 12, 7, 0, 0, tzinfo=UTC),
                "status": "PENDING",
                "detected_at": datetime(2026, 12, 7, 0, 0, tzinfo=UTC),
            }
        ],
        silver_provenance=[
            {
                "symbol": "^AXJO",
                "bar_ts": datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
                "ingested_at": datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
            }
        ],
    )
    results = freshness_checks.run_freshness_checks(
        spark,
        "asx_dev",
        _freshness_slas(),
        ["silver_asx_index_5m"],
        now=datetime(2026, 12, 8, 1, 5, tzinfo=UTC),
    )
    assert results[0]["status"] == "FRESH"
    names = {row["metric_name"] for row in spark.metric_rows}
    assert {
        "arrival_normal",
        "delay_p50_minutes",
        "backlog_open",
        "backlog_oldest_pending_age_minutes",
    } <= names
    assert "HISTORICAL_BACKLOG_AGING" in _alert_types(spark)


def test_every_alert_type_reachable_from_an_entrypoint() -> None:
    spark = _AuditFakeSpark(
        silver_last_event=datetime(2026, 12, 8, 0, 40, tzinfo=UTC),
        silver_last_ingested=datetime(2026, 12, 8, 0, 40, tzinfo=UTC),
        # Gold due bar 01:00 UTC; last event 22:00 the day before is
        # 180m behind, past the 120m Gold SLA -> GOLD_STALE.
        gold_last_event=datetime(2026, 12, 7, 22, 0, tzinfo=UTC),
        gold_last_published=datetime(2026, 12, 7, 22, 0, tzinfo=UTC),
        silver_error=False,
        work_items=[
            {
                "work_item_id": "wi-old",
                "bar_ts": datetime(2026, 12, 7, 0, 0, tzinfo=UTC),
                "status": "PENDING",
                "detected_at": datetime(2026, 12, 7, 0, 0, tzinfo=UTC),
            }
        ],
        gate_failures=[
            {
                "consumer_name": "gold_fact",
                "gate_id": "gate-1",
                "status": "FAIL",
                "evaluated_at": datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
            }
        ],
        conflicts=[
            {
                "quarantine_id": "q-1",
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 99,
                "error_details": "changed values across partitions",
            }
        ],
    )
    # Freshness: SILVER_STALE + GOLD_STALE + HISTORICAL_BACKLOG_AGING
    # + DQ_GATE_FAILED + CORRECTION_CONFLICT.
    freshness_checks.run_freshness_checks(
        spark,
        "asx_dev",
        _freshness_slas(),
        ["silver_asx_index_5m", "gold_fact_asx_index_5m"],
        now=datetime(2026, 12, 8, 1, 10, tzinfo=UTC),  # 12:10 AEDT
    )
    assert {
        "SILVER_STALE",
        "GOLD_STALE",
        "HISTORICAL_BACKLOG_AGING",
        "DQ_GATE_FAILED",
        "CORRECTION_CONFLICT",
    } <= _alert_types(spark)

    # Freshness with a failing Silver read: PIPELINE_FAILED.
    error_spark = _AuditFakeSpark(
        silver_error=True,
        gold_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        gold_last_published=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
    )
    error_results = freshness_checks.run_freshness_checks(
        error_spark,
        "asx_dev",
        _freshness_slas(),
        ["silver_asx_index_5m"],
        now=datetime(2026, 12, 8, 1, 5, tzinfo=UTC),
    )
    assert error_results[0]["status"] == "ERROR"
    assert "PIPELINE_FAILED" in _alert_types(error_spark)
    spark.alerts.extend(error_spark.alerts)

    # Integrity: KAFKA_OFFSET_GAP + DUPLICATE_BUSINESS_KEY +
    # CDF_PROGRESS_STALLED + GOLD_CORRECTION_INCOMPLETE.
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

    integrity_spark = _AuditFakeSpark(
        offsets=(41, 43),  # gap at 42
        duplicate_keys=[{"symbol": "^AXJO", "bar_ts": BAR}],
        cursors={"gold_fact": 7, "gold_daily": 7, "gold_ma": 5},
        progress={
            "gold_fact": NOW - timedelta(minutes=5),
            "gold_daily": NOW - timedelta(minutes=5),
            "gold_ma": NOW - timedelta(minutes=61),
        },
        completed_items=[
            {
                "work_item_id": "hwi-1",
                "bar_ts": BAR,
                "replay_run_id": "bf-1",
                "completed_at": NOW - timedelta(hours=2),  # past MA window
            }
        ],
        fact_close=9090.0,  # Gold fact still holds the old close
        silver_day_rows=[
            _bar_row(0, 9100.0),
            _bar_row(5, 9101.0),
            _bar_row(10, 9102.0),
        ],
        ma_rows=[
            {"bar_ts": BAR + timedelta(minutes=m), "ma5": None, "ma20": None}
            for m in (0, 5, 10)
        ],
    )
    pipeline_integrity_checks.run_integrity_checks(
        integrity_spark, "asx_dev", now=NOW
    )
    assert {
        "KAFKA_OFFSET_GAP",
        "DUPLICATE_BUSINESS_KEY",
        "CDF_PROGRESS_STALLED",
        "GOLD_CORRECTION_INCOMPLETE",
    } <= _alert_types(integrity_spark)
    spark.alerts.extend(integrity_spark.alerts)

    # Recon: EOD_GAP (gap remains after replay), plus
    # HISTORICAL_BACKFILL_FAILED and SOURCE_HISTORY_UNAVAILABLE.
    expected = expected_session_slots(TUE)
    recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=lambda s, c, d: list(expected[:-1]),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=lambda s, c, d, ts: {
            "fact": set(),
            "ma": set(),
            "daily_present": False,
        },
        backfill_fn=lambda p: {"replay_id": p.replay_id},
        now=NOW,
        execute=True,
        incident_id="INC-1",
    )
    assert "EOD_GAP" in _alert_types(spark)
    with pytest.raises(RuntimeError):
        recon_eod.run_reconciliation(
            spark,
            "asx_dev",
            TUE,
            read_silver_fn=lambda s, c, d: list(expected[:-1]),
            read_work_items_fn=lambda s, c, ts: [],
            read_gold_fn=lambda s, c, d, ts: {
                "fact": set(),
                "ma": set(),
                "daily_present": True,
            },
            backfill_fn=lambda p: (_ for _ in ()).throw(
                RuntimeError("backfill exploded")
            ),
            now=NOW,
            execute=True,
            incident_id="INC-1",
        )
    assert "HISTORICAL_BACKFILL_FAILED" in _alert_types(spark)
    recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=lambda s, c, d: list(expected[:-1]),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=lambda s, c, d, ts: {
            "fact": set(),
            "ma": set(),
            "daily_present": True,
        },
        backfill_fn=lambda p: (_ for _ in ()).throw(
            PipelineError("SOURCE_UNAVAILABLE", "no source history")
        ),
        now=NOW,
        execute=True,
        incident_id="INC-1",
    )
    assert "SOURCE_HISTORY_UNAVAILABLE" in _alert_types(spark)

    assert _alert_types(spark) == set(ALERT_TYPES)


# ---------------------------------------------------------------------------
# M3: MA publication-window grace + gold_ma job
# ---------------------------------------------------------------------------


def _correction_spark(*, completed_minutes_ago: int, ma_rows) -> _AuditFakeSpark:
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

    return _AuditFakeSpark(
        completed_items=[
            {
                "work_item_id": "hwi-1",
                "bar_ts": BAR,
                "replay_run_id": "bf-1",
                "completed_at": NOW - timedelta(minutes=completed_minutes_ago),
            }
        ],
        silver_day_rows=[
            _bar_row(0, 9100.0),
            _bar_row(5, 9101.0),
            _bar_row(10, 9102.0),
        ],
        ma_rows=ma_rows,
    )


def test_correction_within_ma_window_skips_ma_leg() -> None:
    # Completed 10 minutes ago; MA has not published yet (no MA rows)
    # but fact + daily are correct: PASS, no false
    # GOLD_CORRECTION_INCOMPLETE.
    spark = _correction_spark(completed_minutes_ago=10, ma_rows=[])
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    correction = [r for r in results if "correction-" in r["check_id"]]
    assert len(correction) == 1
    assert correction[0]["status"] == "PASS"
    assert "MA leg deferred" in (correction[0]["details"] or "")
    assert "GOLD_CORRECTION_INCOMPLETE" not in _alert_types(spark)


def test_correction_after_ma_window_fails_on_missing_ma() -> None:
    # Completed 2 hours ago — past the hourly MA run — with the same
    # missing MA rows: the MA leg is now due and the check FAILs.
    spark = _correction_spark(completed_minutes_ago=120, ma_rows=[])
    results = pipeline_integrity_checks.run_integrity_checks(
        spark, "asx_dev", now=NOW
    )
    correction = [r for r in results if "correction-" in r["check_id"]]
    assert correction[0]["status"] == "FAIL"
    assert "GOLD_CORRECTION_INCOMPLETE" in _alert_types(spark)


def test_gold_ma_consumer_has_a_job() -> None:
    jobs = (
        Path(__file__).resolve().parents[2]
        / "resources"
        / "asx_index.jobs.yml"
    ).read_text(encoding="utf-8")
    assert "gold_streaming_aggregates" in jobs
    # Phase 7 (DEP2): notebook paths are bundle-relative, not absolute
    # workspace paths (the old "/notebooks/..." form was wrong). They
    # are relative to resources/, so they start with "../" (2026-12-10:
    # plain "notebooks/..." resolved to resources/notebooks/...).
    assert "notebook_path: ../notebooks/gold_streaming_aggregates.py" in jobs
    assert "notebook_path: /notebooks/gold_streaming_aggregates" not in jobs


# ---------------------------------------------------------------------------
# M4 (partial) + L6: spark_python_task CLIs, narrowed monitoring cron
# ---------------------------------------------------------------------------


def test_monitoring_jobs_are_spark_python_tasks_with_narrowed_cron() -> None:
    jobs = (
        Path(__file__).resolve().parents[2]
        / "resources"
        / "asx_index.jobs.yml"
    ).read_text(encoding="utf-8")
    assert 'quartz_cron_expression: "0 0/5 10-15 ? * MON-FRI"' in jobs
    # The MONITORING cron stays narrowed to 10-15: the 16:00 run onwards
    # would only record NOT_APPLICABLE after the 16:00 close. (The
    # Bronze/Silver stream schedules legitimately use 10-16, so this
    # is checked on the monitoring job itself, not the whole file.)
    import yaml

    parsed = yaml.safe_load(jobs)["resources"]["jobs"]["asx_monitoring"]
    assert "10-16" not in parsed["schedule"]["quartz_cron_expression"]
    for cli in (
        "../ops/freshness_checks.py",
        "../ops/pipeline_integrity_checks.py",
        "../ops/recon_eod.py",
    ):
        assert f"python_file: {cli}" in jobs
    assert "notebook_path: /ops/freshness_checks" not in jobs
    assert "notebook_path: /ops/pipeline_integrity_checks" not in jobs
    assert "notebook_path: /ops/recon_eod" not in jobs


# ---------------------------------------------------------------------------
# L3, L8, L9
# ---------------------------------------------------------------------------


def test_raise_alert_escapes_quote_in_dedup_key() -> None:
    from asx_index.ops import raise_alert

    spark = _AuditFakeSpark()
    result = raise_alert(
        spark, "asx_dev", "EOD_GAP", "gap", entity="o'brien",
        now=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
    )
    assert result["dedup_key"] == "EOD_GAP:o'brien"
    assert any("o''brien" in q for q in spark.sql_calls)
    assert len(spark.alerts) == 1


def test_recon_rejects_future_date(monkeypatch) -> None:
    spark = _AuditFakeSpark()
    monkeypatch.setattr(recon_eod, "_get_spark", lambda: spark)
    # --date in the future exits 2 before any Spark work.
    assert recon_eod.main(["--date", "2027-06-01"]) == 2
    # A future trading day is rejected by run_reconciliation too.
    with pytest.raises(ValueError, match="in the future"):
        recon_eod.run_reconciliation(
            spark, "asx_dev", date(2026, 12, 9), now=NOW
        )
    # ... but a future holiday is NOT_APPLICABLE, never a backfill.
    result = recon_eod.run_reconciliation(
        spark, "asx_dev", date(2026, 12, 25), now=NOW
    )
    assert result["status"] == "NOT_APPLICABLE"


def test_integrity_main_bad_partitions_exits_2(monkeypatch) -> None:
    spark = _AuditFakeSpark()
    monkeypatch.setattr(
        pipeline_integrity_checks, "_get_spark", lambda: spark
    )
    assert (
        pipeline_integrity_checks.main(["--partitions", "x"]) == 2
    )
    assert (
        pipeline_integrity_checks.main(["--partitions", "0,1"]) == 0
    )
