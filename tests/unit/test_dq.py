"""DQ rule engine tests (Phase 4, DQ2–DQ5, DQ7).

Pure-Python — no Spark/JVM needed. Covers the rule catalog, actions
and precedence, null handling, hard validation, payload evaluation,
deterministic ids, dataset checks, the Gold gate and quarantine
revalidation. Spark writers (ops.dq_results / quarantine / gate
results) are covered by the opt-in Databricks integration test.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import pytest

from asx_index.dq import (
    ACTION_FAIL,
    ACTION_QUARANTINE,
    ACTION_WARN,
    DISPOSITION_FAILED,
    DISPOSITION_QUARANTINED,
    DISPOSITION_VALID,
    DISPOSITION_WARNED,
    GATE_ERROR,
    GATE_FAIL,
    GATE_PASS,
    DataQualityError,
    Rule,
    apply_rules,
    candidate_fingerprint,
    check_daily_consistency,
    check_fact_consistency,
    check_ma_consistency,
    check_ohlc_values,
    check_unique_keys,
    conflict_quarantine_record,
    default_rules,
    dq_result_rows,
    evaluate_gold_gate,
    evaluate_payload,
    evaluate_record,
    evaluation_id_for,
    gate_id_for,
    quarantine_row,
    raise_if_failed,
    require_gate_pass,
    revalidate_quarantine_record,
    summarize_evaluations,
    validate_quarantine_transition,
)
from asx_index.parse import BarRecord
from asx_index.tables import (
    SilverCandidate,
    compute_daily_aggregate,
    compute_moving_averages,
)

BAR_TS = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)
DAY = date(2026, 12, 8)


def _payload(**overrides):
    data = {
        "symbol": "^AXJO",
        "bar_ts": "2026-12-07T23:00:00Z",
        "open": 8500.0,
        "high": 8510.0,
        "low": 8495.0,
        "close": 8505.0,
        "volume": 123456,
    }
    data.update(overrides)
    return data


def _bytes(**overrides) -> bytes:
    return json.dumps(_payload(**overrides)).encode("utf-8")


def _bar(minute: int = 0, close: float = 8505.0, volume: int | None = 123456) -> BarRecord:
    return BarRecord(
        symbol="^AXJO",
        bar_ts=datetime(2026, 12, 7, 23, minute, tzinfo=UTC),
        open=8500.0,
        high=8510.0,
        low=8495.0,
        close=close,
        volume=volume,
        trading_date=DAY,
    )


def _series(n: int) -> list[BarRecord]:
    base = datetime(2026, 12, 7, 23, 0, tzinfo=UTC)
    return [
        BarRecord(
            symbol="^AXJO",
            bar_ts=base + timedelta(minutes=5 * i),
            open=8500.0,
            high=8510.0,
            low=8495.0,
            close=8500.0 + (i % 10),  # stays inside [low, high]
            volume=123456,
            trading_date=DAY,
        )
        for i in range(n)
    ]


# ---------------------------------------------------------------------------
# DQ2: rule catalog, actions, precedence, nulls
# ---------------------------------------------------------------------------


def test_default_catalog_has_expected_rules_and_actions() -> None:
    rules = {r.name: r.action for r in default_rules()}
    assert rules == {
        "required_fields": ACTION_QUARANTINE,
        "symbol_allowed": ACTION_QUARANTINE,
        "timestamp_aligned": ACTION_QUARANTINE,
        "ohlc_finite": ACTION_QUARANTINE,
        "ohlc_bounds": ACTION_QUARANTINE,
        "volume_nonnegative": ACTION_QUARANTINE,
        "volume_missing": ACTION_WARN,
    }
    assert len(default_rules()) == 7


def test_valid_record_passes_all_rules() -> None:
    result = evaluate_record(_payload(), default_rules())
    assert result.disposition == DISPOSITION_VALID
    assert result.failed_rules == ()
    assert result.warnings == ()


def test_null_volume_is_warn_only_never_quarantine() -> None:
    # Yahoo reports no volume for an index; null is tracked, never
    # replaced with zero and never a rejection.
    result = evaluate_record(_payload(volume=None), default_rules())
    assert result.disposition == DISPOSITION_WARNED
    assert result.failed_rules == ("volume_missing",)
    assert result.warnings == ("volume_missing",)


def test_null_open_is_quarantine_not_warn() -> None:
    result = evaluate_record(_payload(open=None), default_rules())
    assert result.disposition == DISPOSITION_QUARANTINED
    assert "required_fields" in result.failed_rules
    assert "ohlc_finite" in result.failed_rules


def test_high_below_low_is_quarantine() -> None:
    result = evaluate_record(_payload(high=8490.0), default_rules())
    assert result.disposition == DISPOSITION_QUARANTINED
    assert "ohlc_bounds" in result.failed_rules


def test_negative_volume_is_quarantine() -> None:
    result = evaluate_record(_payload(volume=-1), default_rules())
    assert result.disposition == DISPOSITION_QUARANTINED
    assert "volume_nonnegative" in result.failed_rules


def test_wrong_symbol_is_quarantine() -> None:
    result = evaluate_record(_payload(symbol="AAPL"), default_rules())
    assert result.disposition == DISPOSITION_QUARANTINED
    assert "symbol_allowed" in result.failed_rules


def test_misaligned_timestamp_is_quarantine() -> None:
    result = evaluate_record(
        _payload(bar_ts="2026-12-07T23:03:00Z"), default_rules()
    )
    assert result.disposition == DISPOSITION_QUARANTINED
    assert "timestamp_aligned" in result.failed_rules


def test_missing_business_key_can_never_be_valid() -> None:
    # Hard validation backstop: no symbol/bar_ts, no valid row — even
    # with an empty rule list.
    result = evaluate_record({"open": 1.0}, [])
    assert result.disposition == DISPOSITION_QUARANTINED
    assert "required_fields" in result.failed_rules


def test_fail_action_beats_quarantine_beats_warn() -> None:
    rules = (
        Rule("r_fail", "fail rule", ACTION_FAIL, lambda r: False),
        Rule("r_quar", "quarantine rule", ACTION_QUARANTINE, lambda r: False),
        Rule("r_warn", "warn rule", ACTION_WARN, lambda r: False),
    )
    result = evaluate_record(_payload(), rules)
    assert result.disposition == DISPOSITION_FAILED
    assert result.failed_for(ACTION_FAIL) == ("r_fail",)
    assert result.failed_for(ACTION_QUARANTINE) == ("r_quar",)
    assert result.failed_for(ACTION_WARN) == ("r_warn",)


def test_apply_rules_never_multiplies_business_rows() -> None:
    records = [_payload(), _payload(volume=None), _payload(high=8490.0)]
    result = apply_rules(records, default_rules())
    assert result.metrics.evaluated_rows == 3
    assert len(result.valid) == 1
    assert len(result.warned) == 1
    assert len(result.quarantined) == 1
    assert result.metrics.quarantined_rows == 1
    # One record failed two rules; distinct rejected rows (1) !=
    # total per-rule failures (2) — the two must never be conflated.
    multi = evaluate_record(
        _payload(open=None, high=8490.0), default_rules()
    )
    assert len(multi.failed_rules) >= 2
    assert summarize_evaluations([multi]).metrics.quarantined_rows == 1


def test_raise_if_failed_only_on_fail_action() -> None:
    quarantined = apply_rules([_payload(high=8490.0)], default_rules())
    raise_if_failed(quarantined)  # quarantine does not raise
    failed = apply_rules(
        [_payload()],
        (
            Rule("boom", "always fails", ACTION_FAIL, lambda r: False),
        ),
    )
    with pytest.raises(DataQualityError, match="boom"):
        raise_if_failed(failed)


# ---------------------------------------------------------------------------
# DQ2/DQ3: payload evaluation and quarantine records
# ---------------------------------------------------------------------------


def test_evaluate_payload_valid_bar() -> None:
    payload = evaluate_payload(_bytes(), topic="asx_index_5m", partition=0, offset=7)
    assert payload.bar is not None
    assert payload.bar.symbol == "^AXJO"
    assert payload.bar.bar_ts == BAR_TS
    assert payload.quarantine is None
    assert payload.record_evaluation.disposition == DISPOSITION_VALID


def test_evaluate_payload_malformed_json_is_quarantine() -> None:
    payload = evaluate_payload(b"{not json", topic="t", partition=0, offset=1)
    assert payload.bar is None
    assert payload.quarantine is not None
    assert payload.record_evaluation.disposition == DISPOSITION_QUARANTINED
    # The precise parse rule id is kept on the quarantine record.
    assert "E_JSON_MALFORMED" in payload.quarantine.rule_ids
    # ...while dq_results use the mapped catalog rule name.
    assert "required_fields" in payload.record_evaluation.failed_rules


def test_evaluate_payload_high_low_quarantine_keeps_parse_rule_id() -> None:
    payload = evaluate_payload(_bytes(high=8490.0), topic="t", partition=0, offset=2)
    assert payload.quarantine is not None
    assert "E_HIGH_LOW_ORDER" in payload.quarantine.rule_ids
    assert "ohlc_bounds" in payload.record_evaluation.failed_rules


def test_evaluate_payload_null_volume_is_warned_not_quarantined() -> None:
    payload = evaluate_payload(_bytes(volume=None), topic="t", partition=0, offset=3)
    assert payload.bar is not None
    assert payload.bar.volume is None
    assert payload.quarantine is None
    assert payload.record_evaluation.disposition == DISPOSITION_WARNED


def test_quarantine_record_is_deterministic_and_keeps_raw() -> None:
    raw = _bytes(high=8490.0)
    first = evaluate_payload(raw, topic="t", partition=0, offset=2).quarantine
    second = evaluate_payload(raw, topic="t", partition=0, offset=2).quarantine
    assert first is not None and second is not None
    assert first.quarantine_id == second.quarantine_id
    assert bytes(first.raw_value) == raw
    assert first.topic == "t" and first.partition == 0 and first.offset == 2


def test_quarantine_row_matches_adr_contract_columns() -> None:
    payload = evaluate_payload(_bytes(high=8490.0), topic="t", partition=0, offset=2)
    assert payload.quarantine is not None
    row = quarantine_row(payload.quarantine, detected_at=BAR_TS)
    assert set(row) == {
        "quarantine_id", "topic", "partition", "offset", "raw_value",
        "failed_rules", "error_details", "detected_at", "status",
        "reprocessed_at",
    }
    assert row["status"] == "NEW"
    assert row["reprocessed_at"] is None


def test_conflict_quarantine_record_keeps_canonical_raw() -> None:
    record = conflict_quarantine_record(
        symbol="^AXJO", bar_ts=BAR_TS, open_=8500.0, high=8510.0,
        low=8495.0, close=8505.0, volume=123456,
        topic="t", partition=0, offset=9, reason="cross-partition",
    )
    assert "correction_precedence" in record.rule_ids
    assert "cross-partition" in record.error_details
    reparsed = json.loads(bytes(record.raw_value))
    assert reparsed["symbol"] == "^AXJO"
    assert reparsed["close"] == 8505.0


# ---------------------------------------------------------------------------
# DQ4: deterministic ids and dq_results rows
# ---------------------------------------------------------------------------


def test_evaluation_id_is_deterministic_and_scoped() -> None:
    kwargs = {
        "dataset": "asx_dev.silver.asx_index_5m",
        "batch_id": 3,
        "run_id": "r1",
        "rule_name": "ohlc_bounds",
    }
    assert evaluation_id_for(**kwargs) == evaluation_id_for(**kwargs)
    assert evaluation_id_for(**kwargs) != evaluation_id_for(
        **{**kwargs, "batch_id": 4}
    )
    assert evaluation_id_for(**kwargs) != evaluation_id_for(
        **{**kwargs, "rule_set_version": "other"}
    )


def test_dq_result_rows_differ_across_batch_ids() -> None:
    """H3: different batch_ids must hash to different evaluation ids.

    evaluation_id_for alone already proves the hash differs; this
    proves the ids that actually get MERGEd into ops.dq_results
    differ per batch, so one batch cannot overwrite another batch's
    DQ history (before the fix, every batch without batch_id hashed
    to the same "unknown" ids).
    """
    result = summarize_evaluations(
        [evaluate_record(_payload(), default_rules())]
    )
    kwargs = {
        "dataset": "asx_dev.silver.asx_index_5m",
        "run_id": None,
        "rules": default_rules(),
        "result": result,
        "evaluated_at": BAR_TS,
    }
    ids_b1 = {r["evaluation_id"] for r in dq_result_rows(batch_id=1, **kwargs)}
    ids_b2 = {r["evaluation_id"] for r in dq_result_rows(batch_id=2, **kwargs)}
    assert ids_b1 and ids_b1.isdisjoint(ids_b2)
    # The same batch replays to the same ids (idempotent MERGE target).
    assert {
        r["evaluation_id"] for r in dq_result_rows(batch_id=1, **kwargs)
    } == ids_b1


def test_dq_result_rows_include_pass_rows_and_rejected_counts() -> None:
    evaluations = [
        evaluate_record(_payload(), default_rules()),
        evaluate_record(_payload(volume=None), default_rules()),
        evaluate_record(_payload(high=8490.0), default_rules()),
    ]
    result = summarize_evaluations(evaluations)
    rows = dq_result_rows(
        dataset="asx_dev.silver.asx_index_5m",
        batch_id=1,
        run_id=None,
        rules=default_rules(),
        result=result,
        evaluated_at=BAR_TS,
    )
    assert len(rows) == 7  # one row per rule, PASS rows included
    by_name = {r["rule_name"]: r for r in rows}
    assert by_name["required_fields"]["status"] == "PASS"
    assert by_name["required_fields"]["failed_rows"] == 0
    assert by_name["volume_missing"]["status"] == "WARN"
    assert by_name["volume_missing"]["failed_rows"] == 1
    assert by_name["volume_missing"]["rejected_rows"] == 0  # warn never rejects
    assert by_name["ohlc_bounds"]["status"] == "FAIL"
    assert by_name["ohlc_bounds"]["failed_rows"] == 1
    assert by_name["ohlc_bounds"]["rejected_rows"] == 1
    assert all(r["evaluated_rows"] == 3 for r in rows)


# ---------------------------------------------------------------------------
# DQ5: dataset-level checks
# ---------------------------------------------------------------------------


def test_check_unique_keys_detects_duplicates() -> None:
    rows = [
        {"symbol": "^AXJO", "bar_ts": BAR_TS},
        {"symbol": "^AXJO", "bar_ts": BAR_TS},
    ]
    failures = check_unique_keys(rows, ("symbol", "bar_ts"), "silver_unique_key")
    assert len(failures) == 1
    assert "duplicate key" in failures[0]
    assert check_unique_keys(rows[:1], ("symbol", "bar_ts"), "x") == []


def test_check_ohlc_values_detects_bad_rows() -> None:
    rows = [_payload(), _payload(high=8490.0), _payload(open=None)]
    failures = check_ohlc_values(rows)
    assert any("high < low" in f for f in failures)
    assert any("null open" in f for f in failures)
    assert check_ohlc_values([_payload()]) == []


def test_check_fact_consistency_matches_silver() -> None:
    bars = [_bar(0), _bar(5)]
    fact = [
        {"symbol": "^AXJO", "bar_ts": b.bar_ts, "open": b.open,
         "high": b.high, "low": b.low, "close": b.close, "volume": b.volume}
        for b in bars
    ]
    assert check_fact_consistency(fact, bars) == []
    tampered = [dict(fact[0], close=9999.0), fact[1]]
    assert check_fact_consistency(tampered, bars) != []
    assert check_fact_consistency(fact[:1], bars) == []  # subset is fine


def test_check_daily_consistency_matches_recomputation() -> None:
    bars = _series(12)
    agg = compute_daily_aggregate("^AXJO", DAY, bars)
    assert agg is not None
    daily = [{
        "symbol": agg.symbol, "trading_date": agg.trading_date,
        "open": agg.open, "high": agg.high, "low": agg.low,
        "close": agg.close, "volume": agg.volume,
        "volume_data_complete": agg.volume_data_complete,
        "bar_count": agg.bar_count,
    }]
    assert check_daily_consistency(daily, bars) == []
    tampered = [dict(daily[0], close=1.0)]
    assert check_daily_consistency(tampered, bars) != []


def test_check_ma_consistency_matches_recomputation() -> None:
    bars = _series(25)
    expected = compute_moving_averages(bars)
    ma_rows = [
        {"symbol": r.symbol, "bar_ts": r.bar_ts, "ma5": r.ma5, "ma20": r.ma20}
        for r in expected
    ]
    assert check_ma_consistency(ma_rows, bars) == []
    # Warm-up rows are NULL, never partial averages.
    assert ma_rows[0]["ma5"] is None and ma_rows[0]["ma20"] is None
    assert ma_rows[4]["ma5"] is not None and ma_rows[4]["ma20"] is None
    tampered = [dict(ma_rows[10], ma5=1.0)] + ma_rows[11:]
    assert check_ma_consistency(tampered, bars) != []


# ---------------------------------------------------------------------------
# DQ6: version-bound Gold gate
# ---------------------------------------------------------------------------


def _fact_rows() -> list[dict]:
    bars = [_bar(0), _bar(5)]
    return [
        {"symbol": b.symbol, "bar_ts": b.bar_ts, "open": b.open,
         "high": b.high, "low": b.low, "close": b.close, "volume": b.volume}
        for b in bars
    ]


def test_gate_passes_valid_fact_candidate() -> None:
    decision = evaluate_gold_gate("gold_fact", 11, 15, _fact_rows())
    assert decision.status == GATE_PASS
    assert decision.gate_id == gate_id_for(
        "gold_fact", 11, 15, candidate_fingerprint(_fact_rows())
    )


def test_gate_fails_duplicate_keys_and_is_version_bound() -> None:
    rows = _fact_rows() + [_fact_rows()[0]]
    first = evaluate_gold_gate("gold_fact", 11, 15, rows)
    assert first.status == GATE_FAIL
    assert "duplicate key" in first.failed_checks[0]
    # Same rows, different version range -> different gate id.
    second = evaluate_gold_gate("gold_fact", 12, 15, rows)
    assert second.gate_id != first.gate_id
    with pytest.raises(DataQualityError, match="FAIL"):
        require_gate_pass(first)


def test_gate_unknown_consumer_is_error_never_silent_pass() -> None:
    decision = evaluate_gold_gate("gold_nope", 0, 1, _fact_rows())
    assert decision.status == GATE_ERROR
    with pytest.raises(DataQualityError, match="ERROR"):
        require_gate_pass(decision)


def test_gate_empty_candidate_passes() -> None:
    assert evaluate_gold_gate("gold_fact", 0, 0, []).status == GATE_PASS


def test_gate_daily_needs_silver_bars() -> None:
    bars = _series(12)
    agg = compute_daily_aggregate("^AXJO", DAY, bars)
    assert agg is not None
    daily = [{
        "symbol": agg.symbol, "trading_date": agg.trading_date,
        "open": agg.open, "high": agg.high, "low": agg.low,
        "close": agg.close, "volume": agg.volume,
        "volume_data_complete": agg.volume_data_complete,
        "bar_count": agg.bar_count,
    }]
    assert evaluate_gold_gate(
        "gold_daily", 0, 3, daily, silver_bars=bars
    ).status == GATE_PASS
    assert evaluate_gold_gate("gold_daily", 0, 3, daily).status == GATE_ERROR


def test_gate_ma_needs_silver_bars_and_checks_consistency() -> None:
    bars = _series(25)
    expected = compute_moving_averages(bars)
    ma_rows = [
        {"symbol": r.symbol, "bar_ts": r.bar_ts, "ma5": r.ma5, "ma20": r.ma20}
        for r in expected
    ]
    assert evaluate_gold_gate(
        "gold_ma", 0, 3, ma_rows, silver_bars=bars
    ).status == GATE_PASS
    assert evaluate_gold_gate("gold_ma", 0, 3, ma_rows).status == GATE_ERROR
    tampered = [dict(ma_rows[10], ma20=1.0)] + ma_rows[11:]
    decision = evaluate_gold_gate("gold_ma", 0, 3, tampered, silver_bars=bars)
    assert decision.status == GATE_FAIL


def test_require_gate_pass_accepts_pass() -> None:
    require_gate_pass(evaluate_gold_gate("gold_fact", 0, 0, []))


# ---------------------------------------------------------------------------
# DQ7: quarantine review
# ---------------------------------------------------------------------------


def test_quarantine_transition_rules() -> None:
    validate_quarantine_transition("NEW", "REVIEWED")
    validate_quarantine_transition("NEW", "REPROCESSED")
    validate_quarantine_transition("REVIEWED", "REPROCESSED")
    validate_quarantine_transition("REVIEWED", "IGNORED")
    with pytest.raises(ValueError, match="illegal quarantine transition"):
        validate_quarantine_transition("NEW", "NEW")
    with pytest.raises(ValueError, match="illegal quarantine transition"):
        validate_quarantine_transition("REPROCESSED", "REVIEWED")
    with pytest.raises(ValueError, match="illegal quarantine transition"):
        validate_quarantine_transition("IGNORED", "REPROCESSED")


def test_revalidate_valid_record_is_reprocessable() -> None:
    result = revalidate_quarantine_record(
        _bytes(), topic="t", partition=0, offset=1,
        kafka_timestamp=BAR_TS + timedelta(minutes=10),
    )
    assert result.disposition == "reprocessable"
    assert result.bar is not None


def test_revalidate_still_invalid_stays_invalid() -> None:
    result = revalidate_quarantine_record(
        b"{not json", topic="t", partition=0, offset=1,
        kafka_timestamp=BAR_TS + timedelta(minutes=10),
    )
    assert result.disposition == "still_invalid"
    assert result.bar is None


def test_revalidate_old_valid_record_is_historical_not_invalid() -> None:
    # Valid bar, arrived 25h after bar_ts: never a DQ failure — it
    # routes to a historical work item.
    result = revalidate_quarantine_record(
        _bytes(), topic="t", partition=0, offset=1,
        kafka_timestamp=BAR_TS + timedelta(hours=25),
    )
    assert result.disposition == "historical_pending"
    assert result.bar is not None


def test_revalidate_old_valid_record_with_approval_is_reprocessable() -> None:
    result = revalidate_quarantine_record(
        _bytes(), topic="t", partition=0, offset=1,
        kafka_timestamp=BAR_TS + timedelta(hours=25),
        approved_override=True,
    )
    assert result.disposition == "reprocessable"


def test_revalidate_conflict_against_current_silver() -> None:
    accepted = SilverCandidate(
        symbol="^AXJO", bar_ts=BAR_TS, open=8500.0, high=8510.0,
        low=8495.0, close=8505.0, volume=123456,
        topic="t", partition=1, offset=20,
    )
    # Same key, changed close (still inside [low, high]), different
    # partition -> conflict.
    result = revalidate_quarantine_record(
        _bytes(close=8506.0), topic="t", partition=0, offset=9,
        kafka_timestamp=BAR_TS + timedelta(minutes=10),
        accepted=accepted,
    )
    assert result.disposition == "conflict"
    # Same key, identical values -> reprocessable (no-op).
    same = revalidate_quarantine_record(
        _bytes(), topic="t", partition=0, offset=9,
        kafka_timestamp=BAR_TS + timedelta(minutes=10),
        accepted=accepted,
    )
    assert same.disposition == "reprocessable"
