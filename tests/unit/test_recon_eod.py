"""Phase 6 (M5): end-of-day reconciliation.

Tests ``ops.recon_eod.run_reconciliation`` with injected readers and
a fake Phase 5 backfill: complete sessions, holidays (NOT_APPLICABLE),
work-item coverage (no duplicate replay), the 5-day lookback bound,
dry-run-first replay, BACKFILLED only after a verified Silver/Gold
recheck, and a blocked replay staying a GAP.
"""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ops"))

import recon_eod

from asx_index.errors import PipelineError
from asx_index.monitoring import expected_session_slots

TUE = date(2026, 12, 8)
NOW = datetime(2026, 12, 8, 5, 35, tzinfo=UTC)  # 16:35 AEDT, after close
DAY_START = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)  # 10:00 AEDT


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


class _ReconFakeSpark:
    """Records MERGE writes; answers alert dedup reads as empty."""

    def __init__(self) -> None:
        self.sql_calls: list[str] = []
        self.dataframes: list[_FakeDF] = []
        self.recon_rows: list[dict] = []

    def createDataFrame(self, rows, schema=None):
        df = _FakeDF(list(rows), schema)
        self.dataframes.append(df)
        return df

    def sql(self, query: str):
        self.sql_calls.append(query)
        if "MERGE INTO asx_dev.ops.reconciliation_results" in query:
            for df in self.dataframes[-1:]:
                self.recon_rows.extend(dict(r) for r in df.rows)
        return _FakeQueryResult([])


def _read_silver_factory(actual: list[datetime]):
    def _read(spark, catalog, day):
        return list(actual)

    return _read


def _gold_coverage_factory(missing=()):
    def _read(spark, catalog, day, bar_ts):
        wanted = set(bar_ts) - set(missing)
        return {"fact": wanted, "ma": wanted, "daily_present": True}

    return _read


def test_complete_session_is_ok_and_no_backfill() -> None:
    spark = _ReconFakeSpark()
    calls: list = []

    def backfill(plan):
        calls.append(plan)
        return {"replay_id": plan.replay_id}

    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=_read_silver_factory(expected_session_slots(TUE)),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=_gold_coverage_factory(),
        backfill_fn=backfill,
        now=NOW,
    )
    assert result["status"] == "OK"
    assert result["expected_count"] == 72
    assert calls == []
    assert spark.recon_rows[0]["status"] == "OK"


def test_holiday_is_not_applicable() -> None:
    spark = _ReconFakeSpark()
    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        date(2026, 12, 25),
        read_silver_fn=lambda s, c, d: (_ for _ in ()).throw(
            AssertionError("Silver must not be read on a holiday")
        ),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=_gold_coverage_factory(),
        backfill_fn=lambda p: (_ for _ in ()).throw(
            AssertionError("no backfill on a holiday")
        ),
        now=NOW,
    )
    assert result["status"] == "NOT_APPLICABLE"
    assert result["expected_count"] == 0


def test_gap_covered_by_open_work_item_requests_no_replay() -> None:
    spark = _ReconFakeSpark()
    expected = expected_session_slots(TUE)
    missing = expected[-2:]
    actual = expected[:-2]
    calls: list = []

    def backfill(plan):
        calls.append(plan)
        return {"replay_id": plan.replay_id}

    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=_read_silver_factory(actual),
        read_work_items_fn=lambda s, c, ts: [
            {"work_item_id": "hwi-1", "bar_ts": ts, "status": "PENDING"}
            for ts in missing
        ],
        read_gold_fn=_gold_coverage_factory(),
        backfill_fn=backfill,
        now=NOW,
    )
    assert result["status"] == "GAP"
    assert result["missing_bar_ts"] == list(missing)
    assert calls == []


def test_gap_beyond_lookback_requests_no_replay() -> None:
    spark = _ReconFakeSpark()
    old_date = date(2026, 12, 1)  # 7 days before NOW
    expected = expected_session_slots(old_date)
    calls: list = []

    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        old_date,
        read_silver_fn=_read_silver_factory(expected[:-1]),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=_gold_coverage_factory(),
        backfill_fn=lambda p: calls.append(p) or {"replay_id": p.replay_id},
        now=NOW,
    )
    assert result["status"] == "GAP"
    assert calls == []


def test_gap_dry_run_validates_plan_without_writes() -> None:
    spark = _ReconFakeSpark()
    expected = expected_session_slots(TUE)
    missing = expected[-1:]
    plans: list = []

    def backfill(plan):
        plans.append(plan)
        return {
            "replay_id": plan.replay_id,
            "present_count": 71,
            "expected_count": 72,
            "missing_slots": missing,
            "coverage_ok": False,
        }

    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=_read_silver_factory(expected[:-1]),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=_gold_coverage_factory(),
        backfill_fn=backfill,
        now=NOW,
        execute=False,
    )
    assert result["status"] == "GAP"
    assert len(plans) == 1
    assert plans[0].dry_run is True
    assert plans[0].start == missing[0]
    assert plans[0].end == missing[0] + timedelta(minutes=5)
    assert result["replay_run_id"] == plans[0].replay_id


def test_gap_execute_backfilled_after_verified_recheck() -> None:
    spark = _ReconFakeSpark()
    expected = expected_session_slots(TUE)
    state = {"silver": expected[:-2]}
    plans: list = []

    def backfill(plan):
        plans.append(plan)
        state["silver"] = expected  # replay lands the missing bars
        return {"replay_id": plan.replay_id, "coverage_ok": True}

    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=lambda s, c, d: list(state["silver"]),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=_gold_coverage_factory(),
        backfill_fn=backfill,
        now=NOW,
        execute=True,
        incident_id="INC-1",
        operator="angela",
    )
    assert result["status"] == "BACKFILLED"
    assert plans[0].execute is True
    assert plans[0].incident_id == "INC-1"
    assert result["replay_run_id"] == plans[0].replay_id


def test_gap_stays_gap_when_recheck_still_missing() -> None:
    spark = _ReconFakeSpark()
    expected = expected_session_slots(TUE)
    missing = expected[-2:]

    def backfill(plan):
        return {"replay_id": plan.replay_id, "coverage_ok": False}

    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=_read_silver_factory(expected[:-2]),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=_gold_coverage_factory(missing=missing),
        backfill_fn=backfill,
        now=NOW,
        execute=True,
        incident_id="INC-1",
    )
    assert result["status"] == "GAP"
    assert len(result["missing_bar_ts"]) == 2
    # An EOD_GAP alert was raised after the failed recheck.
    assert any("MERGE INTO asx_dev.ops.alerts" in q for q in spark.sql_calls)


def test_blocked_backfill_stays_gap_with_unavailable_alert() -> None:
    spark = _ReconFakeSpark()
    expected = expected_session_slots(TUE)

    def backfill(plan):
        raise PipelineError("SOURCE_UNAVAILABLE", "no source history")

    result = recon_eod.run_reconciliation(
        spark,
        "asx_dev",
        TUE,
        read_silver_fn=_read_silver_factory(expected[:-1]),
        read_work_items_fn=lambda s, c, ts: [],
        read_gold_fn=_gold_coverage_factory(),
        backfill_fn=backfill,
        now=NOW,
        execute=True,
        incident_id="INC-1",
    )
    assert result["status"] == "GAP"
    assert any("MERGE INTO asx_dev.ops.alerts" in q for q in spark.sql_calls)


def test_main_argument_validation(monkeypatch) -> None:
    spark = _ReconFakeSpark()
    monkeypatch.setattr(recon_eod, "_get_spark", lambda: spark)
    # --execute without --incident-id is rejected before any Spark work.
    with pytest.raises(SystemExit) as exc:
        recon_eod.main(["--date", "2026-12-08", "--execute"])
    assert exc.value.code == 2
    with pytest.raises(SystemExit) as exc:
        recon_eod.main(["--dry-run", "--execute"])
    assert exc.value.code == 2
    assert recon_eod.main(["--date", "not-a-date"]) == 2
    # A complete session exits 0 (dry-run default).
    monkeypatch.setattr(
        recon_eod,
        "_read_silver_bars",
        lambda s, c, d: expected_session_slots(d),
    )
    assert recon_eod.main(["--date", "2026-12-08"]) == 0
