"""Phase 6 (M1/M3/M6/M7): ASX calendar, freshness, offsets, CDF stall,
Gold correction completeness, lateness/backlog metrics, alert catalog
and deduplicated alert writes.

Pure functions in ``asx_index.monitoring`` plus the ``ops`` writers
and ``raise_alert`` dedup behaviour, tested with a fake Spark that
records createDataFrame/MERGE calls and keeps an in-memory alerts
table.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ops"))

from asx_index.monitoring import (
    ALERT_TYPES,
    AlertEvent,
    aggregate_arrival_metrics,
    backlog_summary,
    check_gold_correction_complete,
    check_offsets,
    check_unique_keys,
    delay_percentiles,
    detect_cdf_stall,
    evaluate_alerts,
    evaluate_freshness,
    expected_session_slots,
    load_slas,
    most_recent_completed_session,
    optional_closing_slots,
    reconcile_session,
    session_close,
    session_kind,
    session_state,
)
from asx_index.ops import (
    ensure_monitoring_tables,
    raise_alert,
    set_alert_status,
    write_freshness_result,
    write_integrity_result,
    write_recon_result,
)

TUE = date(2026, 12, 8)  # normal full trading day (Tuesday)
WED = date(2026, 12, 9)
FRI = date(2026, 12, 11)
SAT = date(2026, 12, 12)
MON = date(2026, 12, 14)
CHRISTMAS = date(2026, 12, 25)  # Friday, closed
BOXING_OBS = date(2026, 12, 28)  # Monday, Boxing Day observed
EARLY_CLOSE = date(2026, 12, 24)  # Thursday, early close 14:10
EARLY_CLOSE_27 = date(2027, 12, 24)
NEW_YEAR_27 = date(2027, 1, 1)  # Friday, closed
UNVERIFIED = date(2028, 6, 10)  # Saturday, beyond calendar coverage
UNVERIFIED_WEEKDAY = date(2028, 6, 12)  # Monday, beyond coverage


def _syd(year: int, month: int, day: int, hour: int, minute: int) -> datetime:
    """Sydney-local time as an aware UTC instant."""
    from zoneinfo import ZoneInfo

    return datetime(year, month, day, hour, minute, tzinfo=ZoneInfo("Australia/Sydney"))


# ---------------------------------------------------------------------------
# M1: ASX calendar
# ---------------------------------------------------------------------------


def test_full_day_is_full_and_closes_1600() -> None:
    assert session_kind(TUE) == "full"
    assert session_close(TUE) == time(16, 0)


def test_known_holidays_are_closed() -> None:
    assert session_kind(CHRISTMAS) == "closed"
    assert session_kind(BOXING_OBS) == "closed"
    assert session_kind(NEW_YEAR_27) == "closed"
    assert session_kind(date(2026, 1, 1)) == "closed"
    assert session_kind(date(2026, 4, 3)) == "closed"  # Good Friday
    assert session_kind(date(2026, 4, 6)) == "closed"  # Easter Monday


def test_early_close_days() -> None:
    assert session_kind(EARLY_CLOSE) == "early_close"
    assert session_close(EARLY_CLOSE) == time(14, 10)
    assert session_kind(EARLY_CLOSE_27) == "early_close"


def test_weekends_are_closed() -> None:
    assert session_kind(SAT) == "closed"
    assert session_kind(date(2026, 12, 13)) == "closed"  # Sunday


def test_anzac_day_2026_saturday_is_not_a_weekday_closure() -> None:
    # 2026-04-25 is a Saturday; the Friday before is a normal session.
    assert date(2026, 4, 25).weekday() == 5
    assert session_kind(date(2026, 4, 24)) == "full"


def test_beyond_calendar_weekday_is_unverified_not_closed() -> None:
    assert session_kind(UNVERIFIED_WEEKDAY) == "unverified"
    assert session_kind(UNVERIFIED) == "closed"  # weekend still closed


def test_expected_slots_full_day_72_and_early_close_50() -> None:
    full = expected_session_slots(TUE)
    assert len(full) == 72
    assert full[0] == datetime(2026, 12, 7, 23, 0, tzinfo=UTC)  # 10:00 AEDT
    assert full[-1] == datetime(2026, 12, 8, 4, 55, tzinfo=UTC)  # 15:55 AEDT
    early = expected_session_slots(EARLY_CLOSE)
    assert len(early) == 50
    assert early[-1] == datetime(2026, 12, 24, 3, 5, tzinfo=UTC)  # 14:05 AEDT


def test_expected_slots_empty_on_closed_and_unverified() -> None:
    assert expected_session_slots(CHRISTMAS) == []
    assert expected_session_slots(UNVERIFIED_WEEKDAY) == []


def test_session_state_boundaries() -> None:
    assert session_state(_syd(2026, 12, 8, 9, 59)) == "before_open"
    assert session_state(_syd(2026, 12, 8, 10, 0)) == "in_session"
    assert session_state(_syd(2026, 12, 8, 15, 59)) == "in_session"
    assert session_state(_syd(2026, 12, 8, 16, 0)) == "after_close"
    assert session_state(_syd(2026, 12, 25, 12, 0)) == "non_trading_day"
    # Early close: 14:10 is after close, 14:05 is still in session.
    assert session_state(_syd(2026, 12, 24, 14, 5)) == "in_session"
    assert session_state(_syd(2026, 12, 24, 14, 10)) == "after_close"


def test_most_recent_completed_session() -> None:
    # Monday 09:00 (before open) -> previous Friday.
    assert most_recent_completed_session(_syd(2026, 12, 14, 9, 0)) == FRI
    # Monday 18:00 (after close) -> Monday itself.
    assert most_recent_completed_session(_syd(2026, 12, 14, 18, 0)) == MON
    # Friday just after close -> Friday itself.
    assert most_recent_completed_session(_syd(2026, 12, 11, 16, 31)) == FRI
    # Saturday midday -> Friday.
    assert most_recent_completed_session(_syd(2026, 12, 12, 12, 0)) == FRI
    # Early-close day after 14:10 -> that day.
    assert most_recent_completed_session(_syd(2026, 12, 24, 15, 0)) == EARLY_CLOSE


# ---------------------------------------------------------------------------
# M3: SLA loading and freshness evaluation
# ---------------------------------------------------------------------------


def test_load_slas_reads_repo_config() -> None:
    path = Path(__file__).resolve().parents[2] / "config" / "data_slas.json"
    slas = load_slas(path)
    assert slas.dataset_sla_minutes["silver_asx_index_5m"] == 5
    assert slas.dataset_sla_minutes["gold_fact_asx_index_5m"] == 120
    assert slas.source_grace_minutes == 30
    assert slas.dataset_first_evaluation_minutes == {
        "gold_fact_asx_index_5m": 65
    }


def test_load_slas_rejects_bad_file(tmp_path: Path) -> None:
    bad = tmp_path / "data_slas.json"
    bad.write_text(json.dumps({"freshness": {"x": {"sla_minutes": 0}}}))
    with pytest.raises(ValueError, match="positive integer"):
        load_slas(bad)
    missing = tmp_path / "nope.json"
    with pytest.raises(FileNotFoundError):
        load_slas(missing)


def test_fresh_when_last_bar_is_the_due_bar() -> None:
    now = _syd(2026, 12, 8, 12, 5)
    last_event = datetime(2026, 12, 8, 0, 55, tzinfo=UTC)  # 11:55 AEDT
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=last_event,
        last_ingested_at=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
        now=now,
        sla_minutes=5,
    )
    assert outcome.status == "FRESH"
    assert outcome.lag_minutes == 0.0
    assert outcome.ingestion_lag_minutes == pytest.approx(4.0)
    assert outcome.bar_due is True


def test_stale_when_due_bar_missing() -> None:
    now = _syd(2026, 12, 8, 12, 10)
    last_event = datetime(2026, 12, 8, 0, 45, tzinfo=UTC)  # 11:45 AEDT
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=last_event,
        last_ingested_at=last_event,
        now=now,
        sla_minutes=5,
    )
    assert outcome.status == "STALE"
    # Due bar 12:00 AEDT (01:00 UTC); lag is event-time, not wall-clock.
    assert outcome.lag_minutes == 15.0
    assert outcome.ingestion_lag_minutes == 25.0


def test_fresh_with_yahoo_publish_lag_and_grace_20() -> None:
    # Healthy state: Yahoo publishes ~20 minutes late, so at an
    # 11:00 check the newest Silver bar is 10:35 (25 minutes old),
    # sometimes 10:30 (30 minutes old). Grace 20 (config) absorbs
    # the provider delay; with the old grace of 5 the same state
    # false-alarmed STALE all day (2026-12-11: Monitoring failed
    # 70 of 72 runs).
    now = _syd(2026, 12, 14, 11, 0)  # Monday
    for hour, minute, lag in ((10, 35, 0.0), (10, 30, 5.0)):
        outcome = evaluate_freshness(
            dataset="silver.asx_index_5m",
            last_event_ts=_syd(2026, 12, 14, hour, minute),
            last_ingested_at=now,
            now=now,
            sla_minutes=5,
            source_grace_minutes=20,
        )
        assert outcome.status == "FRESH"
        assert outcome.lag_minutes == lag
    # The old grace of 5 cannot absorb the provider delay.
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=_syd(2026, 12, 14, 10, 35),
        last_ingested_at=now,
        now=now,
        sla_minutes=5,
        source_grace_minutes=5,
    )
    assert outcome.status == "STALE"
    assert outcome.lag_minutes == 15.0


def test_stale_still_caught_with_grace_20_when_producer_stalls() -> None:
    # Producer stalls after the open: at 11:00 the newest bar is
    # still 10:00. Grace 20 delays detection but does not hide it.
    now = _syd(2026, 12, 14, 11, 0)
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=_syd(2026, 12, 14, 10, 0),
        last_ingested_at=_syd(2026, 12, 14, 10, 30),
        now=now,
        sla_minutes=5,
        source_grace_minutes=20,
    )
    assert outcome.status == "STALE"
    assert outcome.lag_minutes == 35.0


def test_fresh_with_yahoo_delay_30_and_grace_30() -> None:
    # 2026-12-14 live state: Yahoo delay ~30 minutes after bar
    # completion, so at a 14:15 check the newest Silver bar was
    # 13:40 (35 minutes old) and advancing every 5 minutes. Grace
    # 20 computed lag 10 > SLA 5 (STALE all afternoon); grace 30
    # (config, approved 2026-12-14) makes it FRESH, tolerates one
    # extra 5-minute slip, and still catches a stall.
    now = _syd(2026, 12, 14, 14, 15)
    for hour, minute, lag in ((13, 40, 0.0), (13, 35, 5.0)):
        outcome = evaluate_freshness(
            dataset="silver.asx_index_5m",
            last_event_ts=_syd(2026, 12, 14, hour, minute),
            last_ingested_at=now,
            now=now,
            sla_minutes=5,
            source_grace_minutes=30,
        )
        assert outcome.status == "FRESH"
        assert outcome.lag_minutes == lag
    # Grace 20 cannot absorb this delay.
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=_syd(2026, 12, 14, 13, 40),
        last_ingested_at=now,
        now=now,
        sla_minutes=5,
        source_grace_minutes=20,
    )
    assert outcome.status == "STALE"
    assert outcome.lag_minutes == 10.0
    # A stall (bar stuck at 13:30) still trips STALE under grace 30.
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=_syd(2026, 12, 14, 13, 30),
        last_ingested_at=now,
        now=now,
        sla_minutes=5,
        source_grace_minutes=30,
    )
    assert outcome.status == "STALE"
    assert outcome.lag_minutes == 10.0


def test_hourly_gold_not_judged_before_first_publish_window() -> None:
    # 2026-12-15 live state: at 10:52 Gold still held yesterday's
    # 16:05 close (its 11:00 run is the first that can contain
    # today's bars), so lag computed to 1090m and STALE even though
    # Silver was FRESH lag 0. With first evaluation at 11:05 the
    # same state is NOT_APPLICABLE, and a Gold that still has not
    # published by 11:05 alarms STALE as before.
    yesterday_close = _syd(2026, 12, 14, 16, 5)
    outcome = evaluate_freshness(
        dataset="gold_fact_asx_index_5m",
        last_event_ts=yesterday_close,
        last_ingested_at=yesterday_close,
        now=_syd(2026, 12, 15, 10, 52),
        sla_minutes=120,
        source_grace_minutes=30,
        first_evaluation_minutes_after_open=65,
    )
    assert outcome.status == "NOT_APPLICABLE"
    assert outcome.lag_minutes is None
    outcome = evaluate_freshness(
        dataset="gold_fact_asx_index_5m",
        last_event_ts=yesterday_close,
        last_ingested_at=yesterday_close,
        now=_syd(2026, 12, 15, 11, 5),
        sla_minutes=120,
        source_grace_minutes=30,
        first_evaluation_minutes_after_open=65,
    )
    assert outcome.status == "STALE"


def test_no_data_with_bar_due_and_without() -> None:
    # 12:10, no event at all: the 12:00 bar is due.
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=None,
        last_ingested_at=None,
        now=_syd(2026, 12, 8, 12, 10),
        sla_minutes=5,
    )
    assert outcome.status == "NO_DATA"
    assert outcome.bar_due is True
    assert outcome.lag_minutes is None
    # 10:03, no event yet: no bar is due (first bar due 10:10).
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=None,
        last_ingested_at=None,
        now=_syd(2026, 12, 8, 10, 3),
        sla_minutes=5,
    )
    assert outcome.status == "NO_DATA"
    assert outcome.bar_due is False


def test_out_of_session_is_not_applicable_not_stale() -> None:
    # 09:30 before open, and Christmas midday: never STALE.
    for now in (_syd(2026, 12, 8, 9, 30), _syd(2026, 12, 25, 12, 0)):
        outcome = evaluate_freshness(
            dataset="silver.asx_index_5m",
            last_event_ts=None,
            last_ingested_at=None,
            now=now,
            sla_minutes=5,
        )
        assert outcome.status == "NOT_APPLICABLE"
        assert outcome.session_state in ("before_open", "non_trading_day")


def test_prior_session_event_is_not_stale_before_first_bar_due() -> None:
    # 10:03, last event is yesterday's close: nothing overdue yet.
    outcome = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=datetime(2026, 12, 7, 5, 0, tzinfo=UTC),
        last_ingested_at=datetime(2026, 12, 7, 5, 0, tzinfo=UTC),
        now=_syd(2026, 12, 8, 10, 3),
        sla_minutes=5,
    )
    assert outcome.status == "FRESH"
    assert outcome.lag_minutes == 0.0


def test_freshness_dst_safe_across_aedt_to_aest() -> None:
    # DST ends Sunday 2026-04-05 (03:00 AEDT -> 02:00 AEST).
    # Thursday 2026-04-02 11:30 AEDT = 00:30 UTC; Friday 2026-04-03 is
    # Good Friday (closed). Tuesday 2026-04-07 10:30 AEST = 00:30 UTC.
    before = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=datetime(2026, 4, 2, 0, 15, tzinfo=UTC),
        last_ingested_at=datetime(2026, 4, 2, 0, 15, tzinfo=UTC),
        now=datetime(2026, 4, 2, 0, 30, tzinfo=UTC),
        sla_minutes=5,
    )
    assert before.session_state == "in_session"
    assert before.status == "FRESH"
    after = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=datetime(2026, 4, 7, 0, 15, tzinfo=UTC),
        last_ingested_at=datetime(2026, 4, 7, 0, 15, tzinfo=UTC),
        now=datetime(2026, 4, 7, 0, 30, tzinfo=UTC),
        sla_minutes=5,
    )
    assert after.session_state == "in_session"
    assert after.status == "FRESH"


# ---------------------------------------------------------------------------
# M4: offsets, uniqueness, CDF stall, Gold correction completeness
# ---------------------------------------------------------------------------


def test_check_offsets_contiguous_is_pass() -> None:
    result = check_offsets(
        topic="asx_index_5m", partition=0, observed_offsets=[41, 42, 43]
    )
    assert result.status == "PASS"
    assert result.missing_offsets == ()
    assert result.observed_count == 3


def test_check_offsets_confirmed_gap_fails() -> None:
    result = check_offsets(
        topic="asx_index_5m", partition=0, observed_offsets=[41, 43, 44]
    )
    assert result.status == "FAIL"
    assert result.missing_offsets == (42,)


def test_check_offsets_below_retention_is_ambiguous_not_a_fail() -> None:
    result = check_offsets(
        topic="asx_index_5m",
        partition=0,
        observed_offsets=[100, 102, 103],
        retained_min=102,
    )
    assert result.status == "PASS"
    assert result.ambiguous_missing == (101,)
    assert result.missing_offsets == ()


def test_check_offsets_duplicate_is_fail() -> None:
    result = check_offsets(
        topic="asx_index_5m", partition=0, observed_offsets=[41, 41, 42]
    )
    assert result.status == "FAIL"
    assert result.duplicate_offsets == (41,)


def test_check_offsets_no_data_is_not_applicable() -> None:
    result = check_offsets(
        topic="asx_index_5m", partition=0, observed_offsets=[]
    )
    assert result.status == "NOT_APPLICABLE"


def test_check_unique_keys_counts_duplicates() -> None:
    count, keys = check_unique_keys(
        [("^AXJO", "2026-12-08T00:00:00Z"), ("^AXJO", "2026-12-08T00:00:00Z")]
    )
    assert count == 1
    assert keys == [("^AXJO", "2026-12-08T00:00:00Z")]
    count, keys = check_unique_keys([("^AXJO", "2026-12-08T00:00:00Z")])
    assert count == 0 and keys == []


def test_cdf_stall_no_cursor_is_bootstrap_not_a_stall() -> None:
    result = detect_cdf_stall(
        consumer="gold_fact",
        cursor=None,
        current_version=7,
        last_progress_at=None,
        now=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
    )
    assert result.status == "NOT_APPLICABLE"


def test_cdf_stall_caught_up_is_pass_even_with_no_input() -> None:
    result = detect_cdf_stall(
        consumer="gold_fact",
        cursor=7,
        current_version=7,
        last_progress_at=datetime(2026, 12, 7, 5, 0, tzinfo=UTC),
        now=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
    )
    assert result.status == "PASS"


def test_cdf_stall_ahead_is_error() -> None:
    result = detect_cdf_stall(
        consumer="gold_fact",
        cursor=9,
        current_version=7,
        last_progress_at=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
        now=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
    )
    assert result.status == "ERROR"


def test_cdf_stall_behind_beyond_window_fails_within_window_passes() -> None:
    now = datetime(2026, 12, 8, 1, 0, tzinfo=UTC)
    stale = detect_cdf_stall(
        consumer="gold_fact",
        cursor=5,
        current_version=7,
        last_progress_at=now - timedelta(minutes=61),
        now=now,
    )
    assert stale.status == "FAIL"
    progressing = detect_cdf_stall(
        consumer="gold_fact",
        cursor=5,
        current_version=7,
        last_progress_at=now - timedelta(minutes=30),
        now=now,
    )
    assert progressing.status == "PASS"


def _correction_inputs(*, fact_close=9100.0, daily_close=9100.0):
    bar = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
    return {
        "bar_ts": bar,
        "expected_close": 9100.0,
        "fact_row": {"bar_ts": bar, "close": fact_close},
        "expected_daily": {"close": daily_close, "high": 9110.0},
        "daily_row": {"close": daily_close, "high": 9110.0},
        "expected_ma": [
            (bar, 9100.0, None),  # MA20 warm-up NULL is expected
            (bar + timedelta(minutes=5), 9101.0, None),
        ],
        "ma_rows": [
            {"bar_ts": bar, "ma5": 9100.0, "ma20": None},
            {"bar_ts": bar + timedelta(minutes=5), "ma5": 9101.0, "ma20": None},
        ],
    }


def test_gold_correction_complete_with_warmup_nulls() -> None:
    result = check_gold_correction_complete(**_correction_inputs())
    assert result.complete
    assert result.missing_ma == ()


def test_gold_correction_missing_ma_row_fails() -> None:
    inputs = _correction_inputs()
    inputs["ma_rows"] = inputs["ma_rows"][:1]
    result = check_gold_correction_complete(**inputs)
    assert not result.complete
    assert result.ma_ok is False
    assert len(result.missing_ma) == 1


def test_gold_correction_daily_value_within_tolerance_passes() -> None:
    # A float within tolerance but not exactly equal must pass: the
    # daily comparison must not fall through to exact equality.
    inputs = _correction_inputs()
    inputs["daily_row"] = {"close": 9100.0 + 1e-10, "high": 9110.0}
    result = check_gold_correction_complete(**inputs)
    assert result.complete
    assert result.daily_ok is True


def test_gold_correction_stale_fact_fails() -> None:
    result = check_gold_correction_complete(**_correction_inputs(fact_close=9090.0))
    assert not result.complete
    assert result.fact_ok is False
    assert "fact" in result.mismatched


# ---------------------------------------------------------------------------
# M6: delay percentiles, arrival metrics, backlog
# ---------------------------------------------------------------------------


def test_delay_percentiles_nearest_rank_with_sample_count() -> None:
    result = delay_percentiles([5.0, 10.0, 15.0, 20.0, 25.0])
    assert result == {"p50": 15.0, "p95": 25.0, "p99": 25.0, "sample_count": 5}
    assert delay_percentiles([]) == {
        "p50": None,
        "p95": None,
        "p99": None,
        "sample_count": 0,
    }


def test_arrival_metrics_count_distinct_keys_not_retries() -> None:
    records = [
        {
            "business_key": ("^AXJO", "2026-12-08T00:00:00Z"),
            "category": "normal",
            "delay_minutes": 25.0,
            "duplicate_noop": True,  # first record per key wins
        },
        # Identical replay of the same key: must not inflate counts.
        {
            "business_key": ("^AXJO", "2026-12-08T00:00:00Z"),
            "category": "normal",
            "delay_minutes": 25.0,
        },
        {
            "business_key": ("^AXJO", "2026-12-08T00:05:00Z"),
            "category": "automatic_late",
            "delay_minutes": 120.0,
            "correction_accepted": True,
        },
        {
            "business_key": ("^AXJO", "2026-12-07T00:00:00Z"),
            "category": "historical_pending",
            "delay_minutes": 1500.0,
            "correction_conflict": True,
        },
    ]
    metrics = aggregate_arrival_metrics(records)
    assert metrics.normal_count == 1
    assert metrics.late_auto_count == 1
    assert metrics.historical_pending_count == 1
    assert metrics.duplicate_noop_count == 1
    assert metrics.correction_accepted_count == 1
    assert metrics.correction_conflict_count == 1
    assert metrics.delay_sample_count == 3
    assert metrics.delay_p50 == 120.0


def test_backlog_summary_open_counts_and_oldest_pending() -> None:
    now = datetime(2026, 12, 9, 1, 0, tzinfo=UTC)
    items = [
        {
            "work_item_id": "wi-1",
            "status": "PENDING",
            "detected_at": now - timedelta(hours=2),
        },
        {
            "work_item_id": "wi-2",
            "status": "APPROVED",
            "detected_at": now - timedelta(hours=5),
        },
        {"work_item_id": "wi-3", "status": "RUNNING", "detected_at": now},
        {"work_item_id": "wi-4", "status": "COMPLETED", "detected_at": now},
        {"work_item_id": "wi-5", "status": "FAILED", "detected_at": now},
        {"work_item_id": "wi-6", "status": "UNRECOVERABLE", "detected_at": now},
    ]
    summary = backlog_summary(items, now)
    assert summary.open_count == 3
    assert summary.pending_count == 1
    assert summary.approved_count == 1
    assert summary.running_count == 1
    assert summary.failed_count == 1
    assert summary.completed_count == 1
    assert summary.unrecoverable_count == 1
    assert summary.oldest_pending_age_minutes == pytest.approx(300.0)
    assert summary.oldest_pending_work_item_id == "wi-2"


def test_reconcile_session_ok_gap_and_unexpected() -> None:
    expected = expected_session_slots(TUE)
    assert reconcile_session(expected, list(expected)).status == "OK"
    actual = list(expected)[:-2]  # last two slots missing
    comparison = reconcile_session(expected, actual)
    assert comparison.status == "GAP"
    assert len(comparison.missing) == 2
    stray = datetime(2026, 12, 8, 5, 10, tzinfo=UTC)  # 16:10 AEDT, off-slot
    comparison = reconcile_session(expected, list(expected) + [stray])
    assert comparison.status == "GAP"
    assert comparison.unexpected == (stray,)


def test_reconcile_session_optional_closing_bars() -> None:
    # 2026-12-11 live state: 72 session bars + 16:00/16:05 closing
    # bars = actual 74, missing [] -> was GAP; allowlist makes it OK.
    expected = expected_session_slots(TUE)
    optional = optional_closing_slots(TUE)
    assert len(optional) == 2
    comparison = reconcile_session(expected, list(expected) + optional, optional)
    assert comparison.status == "OK"
    assert comparison.unexpected == ()
    # Absent closing bars are not a gap either.
    comparison = reconcile_session(expected, list(expected), optional)
    assert comparison.status == "OK"
    # A non-allowlisted extra bar still GAPs.
    stray = optional[-1] + timedelta(minutes=5)
    comparison = reconcile_session(
        expected, list(expected) + optional + [stray], optional
    )
    assert comparison.status == "GAP"
    assert comparison.unexpected == (stray,)
    # Early-close allowlist covers 14:10 through normal close+5
    # (16:05), tolerating Yahoo's stray 2026-12-24 15:45 bar.
    early_optional = optional_closing_slots(EARLY_CLOSE)
    assert datetime(2026, 12, 24, 4, 45, tzinfo=UTC) in early_optional
    comparison = reconcile_session(
        expected_session_slots(EARLY_CLOSE),
        expected_session_slots(EARLY_CLOSE) + early_optional,
        early_optional,
    )
    assert comparison.status == "OK"
    assert optional_closing_slots(CHRISTMAS) == []


# ---------------------------------------------------------------------------
# M6: alert catalog and evaluate_alerts (alerts never execute anything)
# ---------------------------------------------------------------------------


def test_alert_catalog_has_all_plan_section_9_types() -> None:
    expected = {
        "PIPELINE_FAILED",
        "SILVER_STALE",
        "GOLD_STALE",
        "KAFKA_OFFSET_GAP",
        "DUPLICATE_BUSINESS_KEY",
        "CDF_PROGRESS_STALLED",
        "DQ_GATE_FAILED",
        "EOD_GAP",
        "HISTORICAL_BACKLOG_AGING",
        "HISTORICAL_BACKFILL_FAILED",
        "CORRECTION_CONFLICT",
        "GOLD_CORRECTION_INCOMPLETE",
        "SOURCE_HISTORY_UNAVAILABLE",
    }
    assert set(ALERT_TYPES) == expected


def test_evaluate_alerts_maps_stale_offset_gap_and_eod() -> None:
    stale = evaluate_freshness(
        dataset="silver.asx_index_5m",
        last_event_ts=datetime(2026, 12, 8, 0, 45, tzinfo=UTC),
        last_ingested_at=None,
        now=_syd(2026, 12, 8, 12, 10),
        sla_minutes=5,
    )
    events = evaluate_alerts(
        freshness=[stale],
        integrity_failures=[
            {
                "kind": "offset_gap",
                "topic": "asx_index_5m",
                "partition": 0,
                "details": "1 confirmed missing offset",
            }
        ],
        eod_status="GAP",
        eod_trading_date="2026-12-08",
    )
    assert [e.alert_type for e in events] == [
        "SILVER_STALE",
        "KAFKA_OFFSET_GAP",
        "EOD_GAP",
    ]
    assert all(isinstance(e, AlertEvent) for e in events)


def test_evaluate_alerts_backlog_aging_only_past_threshold() -> None:
    now = datetime(2026, 12, 9, 1, 0, tzinfo=UTC)
    old = backlog_summary(
        [
            {
                "work_item_id": "wi-1",
                "status": "PENDING",
                "detected_at": now - timedelta(hours=25),  # past 24h default
            }
        ],
        now,
    )
    events = evaluate_alerts(backlog=old)
    assert [e.alert_type for e in events] == ["HISTORICAL_BACKLOG_AGING"]
    young = backlog_summary(
        [
            {
                "work_item_id": "wi-1",
                "status": "PENDING",
                "detected_at": now - timedelta(minutes=30),
            }
        ],
        now,
    )
    assert evaluate_alerts(backlog=young) == []


def test_evaluate_alerts_no_backfill_is_ever_triggered() -> None:
    # The mapping is pure data: there is no callable, no plan and no
    # execute flag on any event it returns.
    events = evaluate_alerts(eod_status="GAP", eod_trading_date="2026-12-08")
    assert len(events) == 1
    assert not hasattr(events[0], "execute")
    assert not hasattr(events[0], "backfill_plan")


# ---------------------------------------------------------------------------
# M1/M6: ops writers pass explicit schemas; raise_alert dedups 24h
# ---------------------------------------------------------------------------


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


class _AlertFakeSpark:
    """Fake Spark with an in-memory ops.alerts table."""

    def __init__(self) -> None:
        self.alerts: list[dict] = []
        self.sql_calls: list[str] = []
        self.dataframes: list[_FakeDF] = []

    def createDataFrame(self, rows, schema=None):
        df = _FakeDF(list(rows), schema)
        self.dataframes.append(df)
        return df

    def sql(self, query: str):
        self.sql_calls.append(query)
        if "FROM asx_dev.ops.alerts" in query and "WHERE dedup_key" in query:
            key = query.split("dedup_key = '")[1].split("'")[0]
            rows = [
                _FakeRow(a)
                for a in self.alerts
                if a["dedup_key"] == key and a["status"] == "OPEN"
            ]
            return _FakeQueryResult(rows)
        if "FROM asx_dev.ops.alerts" in query and "WHERE alert_id" in query:
            alert_id = query.split("alert_id = '")[1].split("'")[0]
            rows = [
                _FakeRow(a) for a in self.alerts if a["alert_id"] == alert_id
            ]
            return _FakeQueryResult(rows)
        if query.strip().startswith("UPDATE asx_dev.ops.alerts"):
            alert_id = query.split("alert_id = '")[1].split("'")[0]
            for alert in self.alerts:
                if alert["alert_id"] == alert_id:
                    if "occurrence_count = occurrence_count + 1" in query:
                        alert["occurrence_count"] += 1
                        alert["last_seen_at"] = alert["last_seen_at"]
                    if "SET status = 'ACKNOWLEDGED'" in query:
                        alert["status"] = "ACKNOWLEDGED"
                    if "SET status = 'RESOLVED'" in query:
                        alert["status"] = "RESOLVED"
            return _FakeQueryResult([])
        if "MERGE INTO asx_dev.ops.alerts" in query:
            # write_alert: the row was already captured by
            # createDataFrame; record the MERGE and store it.
            for df in self.dataframes[-1:]:
                for row in df.rows:
                    self.alerts.append(dict(row))
            return _FakeQueryResult([])
        return _FakeQueryResult([])


def test_raise_alert_dedups_within_24h_and_increments() -> None:
    spark = _AlertFakeSpark()
    now = datetime(2026, 12, 8, 1, 0, tzinfo=UTC)
    first = raise_alert(
        spark,
        "asx_dev",
        "SILVER_STALE",
        "silver stale",
        entity="silver.asx_index_5m",
        now=now,
    )
    assert first["deduplicated"] is False
    assert first["occurrence_count"] == 1
    assert len(spark.alerts) == 1
    second = raise_alert(
        spark,
        "asx_dev",
        "SILVER_STALE",
        "silver still stale",
        entity="silver.asx_index_5m",
        now=now + timedelta(hours=2),
    )
    assert second["deduplicated"] is True
    assert second["occurrence_count"] == 2
    assert second["alert_id"] == first["alert_id"]
    assert len(spark.alerts) == 1


def test_raise_alert_new_incident_after_dedup_window() -> None:
    spark = _AlertFakeSpark()
    now = datetime(2026, 12, 8, 1, 0, tzinfo=UTC)
    first = raise_alert(
        spark, "asx_dev", "EOD_GAP", "gap", entity="2026-12-08", now=now
    )
    second = raise_alert(
        spark,
        "asx_dev",
        "EOD_GAP",
        "gap again",
        entity="2026-12-08",
        now=now + timedelta(hours=25),
    )
    assert second["deduplicated"] is False
    assert second["alert_id"] != first["alert_id"]
    assert len(spark.alerts) == 2


def test_raise_alert_rejects_unknown_type_and_severity_from_catalog() -> None:
    spark = _AlertFakeSpark()
    with pytest.raises(ValueError, match="unknown alert type"):
        raise_alert(spark, "asx_dev", "NOT_A_TYPE", "x")
    result = raise_alert(
        spark, "asx_dev", "SOURCE_HISTORY_UNAVAILABLE", "no source",
        entity="2026-12-08",
    )
    assert result["severity"] == "CRITICAL"


def test_set_alert_status_transitions_and_terminal_resolved() -> None:
    spark = _AlertFakeSpark()
    created = raise_alert(
        spark, "asx_dev", "EOD_GAP", "gap", entity="2026-12-08",
        now=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
    )
    alert_id = created["alert_id"]
    set_alert_status(spark, "asx_dev", alert_id, "ACKNOWLEDGED")
    assert spark.alerts[0]["status"] == "ACKNOWLEDGED"
    set_alert_status(spark, "asx_dev", alert_id, "RESOLVED")
    assert spark.alerts[0]["status"] == "RESOLVED"
    with pytest.raises(ValueError, match="illegal alert transition"):
        set_alert_status(spark, "asx_dev", alert_id, "OPEN")
    with pytest.raises(ValueError, match="unknown alert_id"):
        set_alert_status(spark, "asx_dev", "alert:nope", "RESOLVED")


# ---------------------------------------------------------------------------
# M3: freshness entrypoint (ops/freshness_checks.py) with a fake Spark
# ---------------------------------------------------------------------------


class _FreshnessFakeSpark(_AlertFakeSpark):
    """Answers the freshness readers' MAX() queries from canned data."""

    def __init__(
        self,
        *,
        silver_last_event=None,
        silver_last_ingested=None,
        gold_last_event=None,
        gold_last_published=None,
    ) -> None:
        super().__init__()
        self.silver_last_event = silver_last_event
        self.silver_last_ingested = silver_last_ingested
        self.gold_last_event = gold_last_event
        self.gold_last_published = gold_last_published
        self.freshness_rows: list[dict] = []

    def sql(self, query: str):
        self.sql_calls.append(query)
        if "MERGE INTO asx_dev.ops.freshness_results" in query:
            for df in self.dataframes[-1:]:
                self.freshness_rows.extend(dict(r) for r in df.rows)
            return _FakeQueryResult([])
        if "MAX(bar_ts)" in query and "silver.asx_index_5m" in query:
            return _FakeQueryResult(
                [
                    _FakeRow(
                        {
                            "last_event": self.silver_last_event,
                            "last_ingested": self.silver_last_ingested,
                        }
                    )
                ]
            )
        if "MAX(bar_ts)" in query and "gold.fact_asx_index_5m" in query:
            return _FakeQueryResult(
                [_FakeRow({"last_event": self.gold_last_event})]
            )
        if "MAX(updated_at)" in query:
            return _FakeQueryResult(
                [_FakeRow({"last_published": self.gold_last_published})]
            )
        return super().sql(query)


def _freshness_slas():
    from asx_index.monitoring import FreshnessSla

    return FreshnessSla(
        dataset_sla_minutes={
            "silver_asx_index_5m": 5,
            "gold_fact_asx_index_5m": 120,
        },
        source_grace_minutes=5,
    )


def test_run_freshness_checks_fresh_in_session() -> None:
    import freshness_checks

    spark = _FreshnessFakeSpark(
        silver_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        silver_last_ingested=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
        gold_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        gold_last_published=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
    )
    results = freshness_checks.run_freshness_checks(
        spark,
        "asx_dev",
        _freshness_slas(),
        ["silver_asx_index_5m", "gold_fact_asx_index_5m"],
        now=datetime(2026, 12, 8, 1, 5, tzinfo=UTC),  # 12:05 AEDT
    )
    assert [r["status"] for r in results] == ["FRESH", "FRESH"]
    assert len(spark.freshness_rows) == 2
    assert spark.alerts == []  # no alert when fresh


def test_run_freshness_checks_stale_raises_alert() -> None:
    import freshness_checks

    spark = _FreshnessFakeSpark(
        silver_last_event=datetime(2026, 12, 8, 0, 45, tzinfo=UTC),
        silver_last_ingested=datetime(2026, 12, 8, 0, 45, tzinfo=UTC),
        gold_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        gold_last_published=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
    )
    results = freshness_checks.run_freshness_checks(
        spark,
        "asx_dev",
        _freshness_slas(),
        ["silver_asx_index_5m", "gold_fact_asx_index_5m"],
        now=datetime(2026, 12, 8, 1, 10, tzinfo=UTC),  # 12:10 AEDT
    )
    assert results[0]["status"] == "STALE"
    assert results[0]["lag_minutes"] == 15.0
    assert results[1]["status"] == "FRESH"
    assert [a["alert_type"] for a in spark.alerts] == ["SILVER_STALE"]


def test_freshness_main_exit_codes(monkeypatch, tmp_path: Path) -> None:
    import freshness_checks

    spark = _FreshnessFakeSpark(
        silver_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        silver_last_ingested=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
        gold_last_event=datetime(2026, 12, 8, 0, 55, tzinfo=UTC),
        gold_last_published=datetime(2026, 12, 8, 1, 1, tzinfo=UTC),
    )
    monkeypatch.setattr(freshness_checks, "_get_spark", lambda: spark)

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):  # type: ignore[override]
            # 12:05 AEDT on a full trading day: the canned bars are fresh.
            return datetime(2026, 12, 8, 1, 5, tzinfo=UTC)

    monkeypatch.setattr(freshness_checks, "datetime", _FixedDatetime)
    sla_path = (
        Path(__file__).resolve().parents[2] / "config" / "data_slas.json"
    )
    # Bad SLA file exits 2 before any Spark work.
    assert freshness_checks.main(["--sla-file", str(tmp_path / "nope.json")]) == 2
    assert (
        freshness_checks.main(
            ["--catalog", "asx_dev", "--sla-file", str(sla_path)]
        )
        == 0
    )


def test_monitoring_writers_merge_into_ops_tables() -> None:
    spark = _AlertFakeSpark()
    now = datetime(2026, 12, 8, 1, 0, tzinfo=UTC)
    ensure_monitoring_tables(spark, "asx_dev")
    assert any(
        "CREATE TABLE IF NOT EXISTS asx_dev.ops.freshness_results" in q
        for q in spark.sql_calls
    )
    assert any(
        "CREATE TABLE IF NOT EXISTS asx_dev.ops.alerts" in q
        for q in spark.sql_calls
    )
    write_freshness_result(
        spark,
        "asx_dev",
        {
            "check_id": "fresh:silver.asx_index_5m:20261208T0100",
            "dataset": "silver.asx_index_5m",
            "checked_at": now,
            "last_event_ts": now - timedelta(minutes=5),
            "last_ingested_at": now,
            "lag_minutes": 0.0,
            "sla_minutes": 5,
            "status": "FRESH",
        },
    )
    write_integrity_result(
        spark,
        "asx_dev",
        {
            "check_id": "integ:asx_index_5m:0:20261208T0100",
            "dataset": "silver.asx_index_5m",
            "topic": "asx_index_5m",
            "partition": 0,
            "expected_offsets": 100,
            "observed_offsets": 100,
            "missing_offsets": 0,
            "duplicate_business_keys": 0,
            "checked_at": now,
            "status": "PASS",
            "details": "offsets contiguous in retained range",
        },
    )
    write_recon_result(
        spark,
        "asx_dev",
        {
            "recon_id": "recon:^AXJO:2026-12-08:20261208T0100",
            "symbol": "^AXJO",
            "trading_date_sydney": date(2026, 12, 8),
            "session_type": "full",
            "expected_count": 72,
            "actual_distinct_count": 72,
            "missing_bar_ts": [],
            "unexpected_bar_ts": [],
            "replay_run_id": None,
            "checked_at": now,
            "status": "OK",
        },
    )
    merged = [q for q in spark.sql_calls if q.strip().startswith("MERGE INTO")]
    assert any("asx_dev.ops.freshness_results" in q for q in merged)
    assert any("asx_dev.ops.integrity_results" in q for q in merged)
    assert any("asx_dev.ops.reconciliation_results" in q for q in merged)
    # Every writer passes an explicit schema (Phase 5 audit M1).
    assert all(df.schema is not None for df in spark.dataframes)
