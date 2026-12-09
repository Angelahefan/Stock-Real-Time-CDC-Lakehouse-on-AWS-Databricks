"""Data-quality rule engine, quarantine, metrics and Gold gates (Phase 4).

Design (see ``docs/plans/phase-4-data-quality.md`` and ADR-001–005):

- **Validity is independent of age.** Lateness is operational routing
  (Phase 3 ``classify_arrival``), never a DQ failure. A valid bar older
  than 24 hours is routed to a historical work item, never quarantined
  merely for age. A duplicate identical bar is a no-op, not invalid.
- **Rule** is ``Rule(name, condition, action)`` with actions limited to
  ``quarantine`` / ``warn`` / ``fail``. ``condition`` is the stable,
  human-readable controlled expression text (audit/reproducibility);
  ``check`` is the pure-Python predicate implementing exactly that
  expression. No user-controlled SQL is ever interpolated or executed.
  A predicate returning ``None`` (unknown) counts as failed unless the
  rule explicitly allows null.
- **Hard validation:** malformed JSON, a missing business key
  (``symbol``/``bar_ts``) and an unparseable ``bar_ts`` can never become
  valid Silver rows — ``evaluate_record`` forces quarantine even if a
  caller supplies a rule list without ``required_fields``.
- **Precedence:** ``fail`` > ``quarantine`` > ``warn``. Multiple failures
  per record are all reported; metrics count distinct rejected rows
  separately from total per-rule failures.
- **Deterministic ids:** quarantine ids come from source identity +
  payload hash (``parse.QuarantineRecord``); evaluation ids hash the
  dataset/batch/run/rule/rule-set identity; gate ids hash the consumer +
  CDF version range + candidate fingerprint (``tables`` re-exports these).
- **Table contracts** follow ADR-005 §6.5–6.7 exactly (``ops.quarantine``,
  ``ops.dq_results``, ``ops.dq_gate_results``). The phase-4 plan §6 lists
  additional recommended fields (``source_layer``, ``raw_key``,
  ``rule_set_version``, ``batch_id``, ``details`` …) that are NOT in the
  ADR contract; they are not added as columns. Instead the rule-set
  version and batch/run context are encoded in the deterministic
  evaluation/gate ids, and the precise parse rule ids are preserved on
  quarantine records. Changing the deployed table schemas would be an
  architecture change and is out of scope for Phase 4.
- **Parse vs DQ rule ids:** structural failures are detected by
  ``parse`` with stable ``E_*`` ids, which are stored verbatim on
  quarantine records. ``ops.dq_results`` rows are keyed by the Phase 4
  catalog rule names; ``PARSE_RULE_TO_DQ_RULE`` maps between them.
- **Gold gate:** a candidate is a deterministic job-scoped row list
  pinned to a Silver CDF version range (no permanent candidate table).
  ``evaluate_gold_gate`` validates it; ``FAIL``/``ERROR`` blocks the
  target write and the cursor advance. A past ``PASS`` never authorizes
  a newly corrected candidate (different version range/content ⇒
  different ``gate_id``). Missing validation inputs are ``ERROR``, never
  a silent pass.

Pure-Python decision logic (no Spark/JVM) is unit-testable locally.
Spark/Delta writers live in ``asx_index.ops``; ``tables.merge_silver``
and the Gold consumers call into this module.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from asx_index.parse import (
    RULE_BAR_ALIGNMENT,
    RULE_HIGH_LOW_ORDER,
    RULE_INVALID_SYMBOL,
    RULE_INVALID_TIMESTAMP,
    RULE_INVALID_VOLUME,
    RULE_JSON_MALFORMED,
    RULE_MISSING_FIELD,
    RULE_NON_FINITE_OHLC,
    RULE_NOT_OBJECT,
    RULE_OPEN_CLOSE_RANGE,
    BarRecord,
    QuarantineRecord,
    parse_record,
)

#: Stable rule-set version. Bump only with an approved rule change; the
#: version is part of deterministic evaluation ids.
RULE_SET_VERSION = "asx-dq-1"

#: Rule actions (plan §4.1). ``fail`` blocks the task after evidence is
#: recorded; ``quarantine`` excludes the row from Silver; ``warn`` keeps
#: a structurally valid row with a warning.
ACTION_QUARANTINE = "quarantine"
ACTION_WARN = "warn"
ACTION_FAIL = "fail"
ACTIONS = (ACTION_QUARANTINE, ACTION_WARN, ACTION_FAIL)

#: Record dispositions, in precedence order fail > quarantine > warn.
DISPOSITION_VALID = "valid"
DISPOSITION_WARNED = "warned"
DISPOSITION_QUARANTINED = "quarantined"
DISPOSITION_FAILED = "failed"

#: Gate statuses (ADR-005 §6.7). FAIL and ERROR both block publication.
GATE_PASS = "PASS"
GATE_FAIL = "FAIL"
GATE_ERROR = "ERROR"

#: Quarantine lifecycle statuses (ADR-005 §6.5).
QUARANTINE_NEW = "NEW"
QUARANTINE_REVIEWED = "REVIEWED"
QUARANTINE_REPROCESSED = "REPROCESSED"
QUARANTINE_IGNORED = "IGNORED"
QUARANTINE_STATUSES = (
    QUARANTINE_NEW,
    QUARANTINE_REVIEWED,
    QUARANTINE_REPROCESSED,
    QUARANTINE_IGNORED,
)

#: Allowed quarantine status transitions. No transition out of a
#: terminal state (REPROCESSED / IGNORED).
QUARANTINE_TRANSITIONS: dict[str, frozenset[str]] = {
    QUARANTINE_NEW: frozenset(
        {QUARANTINE_REVIEWED, QUARANTINE_REPROCESSED, QUARANTINE_IGNORED}
    ),
    QUARANTINE_REVIEWED: frozenset(
        {QUARANTINE_REPROCESSED, QUARANTINE_IGNORED}
    ),
    QUARANTINE_REPROCESSED: frozenset(),
    QUARANTINE_IGNORED: frozenset(),
}

#: Gold consumers gated by this module (ADR-002).
GOLD_CONSUMERS = ("gold_fact", "gold_daily", "gold_ma")

#: Dataset-level rule names (plan §4.2).
RULE_SILVER_UNIQUE_KEY = "silver_unique_key"
RULE_GOLD_FACT_UNIQUE_KEY = "gold_fact_unique_key"
RULE_GOLD_DAILY_UNIQUE_KEY = "gold_daily_unique_key"
RULE_GOLD_MA_UNIQUE_KEY = "gold_ma_unique_key"
RULE_GOLD_DAILY_CONSISTENCY = "gold_daily_consistency"
RULE_MA_CONSISTENCY = "ma_consistency"
RULE_CORRECTION_PRECEDENCE = "correction_precedence"


def validate_quarantine_transition(old: str, new: str) -> None:
    """Raise ValueError on an illegal quarantine status transition."""
    if old not in QUARANTINE_STATUSES or new not in QUARANTINE_STATUSES:
        raise ValueError(f"unknown quarantine status: {old!r} -> {new!r}")
    if new not in QUARANTINE_TRANSITIONS[old]:
        raise ValueError(
            f"illegal quarantine transition: {old!r} -> {new!r}"
        )


class DataQualityError(ValueError):
    """A critical data-quality failure.

    Raised only after evidence (quarantine rows, DQ metrics, gate
    result) has been recorded. Never catch it and report task success.
    """

    def __init__(
        self,
        message: str,
        *,
        rule_names: tuple[str, ...] = (),
        failed_rows: int = 0,
        details: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.rule_names = rule_names
        self.failed_rows = failed_rows
        self.details = details


@dataclass(frozen=True)
class Rule:
    """A data-quality rule.

    ``condition`` is the stable controlled expression text (audit only);
    ``check`` is the pure-Python predicate implementing exactly that
    expression over a normalized record dict. The predicate returns
    ``True`` (valid), ``False`` (failed) or ``None`` (unknown — counts
    as failed unless ``null_allowed`` is set).
    """

    name: str
    condition: str
    action: Literal["quarantine", "warn", "fail"]
    check: Callable[[dict[str, Any]], bool | None]
    null_allowed: bool = False

    def __post_init__(self) -> None:
        if self.action not in ACTIONS:
            raise ValueError(
                f"unknown rule action {self.action!r} for rule "
                f"{self.name!r}; expected one of {ACTIONS}"
            )


#: Parse-level (``E_*``) rule id -> Phase 4 catalog rule name. The
#: precise ``E_*`` id stays on the quarantine record; dq_results rows
#: are keyed by the catalog name so metrics are comparable across the
#: pipeline.
PARSE_RULE_TO_DQ_RULE: dict[str, str] = {
    RULE_JSON_MALFORMED: "required_fields",
    RULE_NOT_OBJECT: "required_fields",
    RULE_MISSING_FIELD: "required_fields",
    RULE_INVALID_SYMBOL: "symbol_allowed",
    RULE_INVALID_TIMESTAMP: "required_fields",
    RULE_NON_FINITE_OHLC: "ohlc_finite",
    RULE_HIGH_LOW_ORDER: "ohlc_bounds",
    RULE_OPEN_CLOSE_RANGE: "ohlc_bounds",
    RULE_BAR_ALIGNMENT: "timestamp_aligned",
    RULE_INVALID_VOLUME: "volume_nonnegative",
}


# ---------------------------------------------------------------------------
# Record predicates (the rule catalog, plan §4.2)
# ---------------------------------------------------------------------------


def _record_bar_ts(record: dict[str, Any]) -> datetime | None:
    """Parse the record's bar_ts to an aware UTC datetime, or None."""
    raw = record.get("bar_ts")
    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            return None
        return raw.astimezone(UTC)
    if isinstance(raw, str) and raw:
        text = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return None
        return parsed.astimezone(UTC)
    return None


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _check_required_fields(record: dict[str, Any]) -> bool | None:
    for field_name in ("symbol", "bar_ts", "open", "high", "low", "close"):
        if record.get(field_name) is None:
            return False
    if not isinstance(record.get("symbol"), str) or not record["symbol"]:
        return False
    return _record_bar_ts(record) is not None


def _check_symbol_allowed(record: dict[str, Any]) -> bool | None:
    return record.get("symbol") == "^AXJO"


def _check_timestamp_aligned(record: dict[str, Any]) -> bool | None:
    bar_ts = _record_bar_ts(record)
    if bar_ts is None:
        return None
    return (
        bar_ts.minute % 5 == 0
        and bar_ts.second == 0
        and bar_ts.microsecond == 0
    )


def _check_ohlc_finite(record: dict[str, Any]) -> bool | None:
    values = [record.get(f) for f in ("open", "high", "low", "close")]
    if any(v is None for v in values):
        return None
    return all(_is_finite_number(v) for v in values)


def _check_ohlc_bounds(record: dict[str, Any]) -> bool | None:
    values = [record.get(f) for f in ("open", "high", "low", "close")]
    if any(v is None or not _is_finite_number(v) for v in values):
        return None
    open_v, high_v, low_v, close_v = (float(v) for v in values)
    return (
        high_v >= low_v
        and low_v <= open_v <= high_v
        and low_v <= close_v <= high_v
    )


def _check_volume_nonnegative(record: dict[str, Any]) -> bool | None:
    volume = record.get("volume")
    if volume is None:
        return True
    if isinstance(volume, bool):
        return False
    if isinstance(volume, int):
        return volume >= 0
    if isinstance(volume, float) and volume.is_integer():
        return volume >= 0
    return False


def _check_volume_missing(record: dict[str, Any]) -> bool | None:
    """Warn rule: fails (warns) when the source volume is null.

    A null volume is tracked, never silently replaced with zero.
    """
    return record.get("volume") is not None


def default_rules() -> tuple[Rule, ...]:
    """The Phase 4 record-level rule catalog (plan §4.2).

    ``correction_precedence`` is a candidate-level rule, not a record
    rule — it is enforced by ``tables`` dedup/resolution (ADR-001) and
    reported through ``check_correction_precedence`` below.
    """
    return (
        Rule(
            "required_fields",
            "symbol IS NOT NULL AND bar_ts IS NOT NULL AND open IS NOT "
            "NULL AND high IS NOT NULL AND low IS NOT NULL AND close "
            "IS NOT NULL",
            ACTION_QUARANTINE,
            _check_required_fields,
        ),
        Rule(
            "symbol_allowed",
            "symbol = '^AXJO'",
            ACTION_QUARANTINE,
            _check_symbol_allowed,
        ),
        Rule(
            "timestamp_aligned",
            "bar_ts aligned to a 5-minute UTC boundary",
            ACTION_QUARANTINE,
            _check_timestamp_aligned,
        ),
        Rule(
            "ohlc_finite",
            "open, high, low, close are finite numbers",
            ACTION_QUARANTINE,
            _check_ohlc_finite,
        ),
        Rule(
            "ohlc_bounds",
            "high >= low AND low <= open <= high AND "
            "low <= close <= high",
            ACTION_QUARANTINE,
            _check_ohlc_bounds,
        ),
        Rule(
            "volume_nonnegative",
            "volume IS NULL OR (volume is an integer AND volume >= 0)",
            ACTION_QUARANTINE,
            _check_volume_nonnegative,
        ),
        Rule(
            "volume_missing",
            "volume IS NOT NULL",
            ACTION_WARN,
            _check_volume_missing,
        ),
    )


# ---------------------------------------------------------------------------
# Record / batch evaluation (DQ2)
# ---------------------------------------------------------------------------


def _has_business_key(record: dict[str, Any]) -> bool:
    """Hard validation: a record without symbol + parseable bar_ts can
    never become a valid Silver row, whatever rules a caller supplies."""
    symbol = record.get("symbol")
    if not isinstance(symbol, str) or not symbol:
        return False
    return _record_bar_ts(record) is not None


@dataclass
class RecordEvaluation:
    """Outcome of evaluating one record against a rule list."""

    record: dict[str, Any]
    failed_rules: tuple[str, ...] = ()
    failed_by_action: tuple[tuple[str, tuple[str, ...]], ...] = ()
    disposition: str = DISPOSITION_VALID
    warnings: tuple[str, ...] = ()

    def failed_for(self, action: str) -> tuple[str, ...]:
        """Rule names that failed with the given action (empty if none)."""
        for act, names in self.failed_by_action:
            if act == action:
                return names
        return ()


@dataclass
class DQMetrics:
    """Deterministic batch metrics.

    ``rule_failures`` counts total per-rule failures;
    ``quarantined_rows``/``failed_rows`` count distinct rejected rows —
    the two must never be conflated.
    """

    evaluated_rows: int = 0
    valid_rows: int = 0
    warned_rows: int = 0
    quarantined_rows: int = 0
    failed_rows: int = 0
    rule_failures: dict[str, int] = field(default_factory=dict)
    rule_warnings: dict[str, int] = field(default_factory=dict)


@dataclass
class EvaluationResult:
    """Batch evaluation: valid / warned / quarantined / failed sets."""

    evaluations: list[RecordEvaluation] = field(default_factory=list)
    valid: list[dict[str, Any]] = field(default_factory=list)
    warned: list[dict[str, Any]] = field(default_factory=list)
    quarantined: list[dict[str, Any]] = field(default_factory=list)
    failed: list[dict[str, Any]] = field(default_factory=list)
    metrics: DQMetrics = field(default_factory=DQMetrics)
    rule_set_version: str = RULE_SET_VERSION


def evaluate_record(
    record: dict[str, Any],
    rules: tuple[Rule, ...] | list[Rule],
    *,
    rule_set_version: str = RULE_SET_VERSION,
) -> RecordEvaluation:
    """Evaluate one record. Multiple failures are all reported.

    Precedence: any ``fail`` → ``failed``; else any ``quarantine`` →
    ``quarantined``; else any ``warn`` → ``warned``; else ``valid``.
    A null/unknown predicate counts as failed unless the rule allows
    null. A record without a business key is forced to ``quarantined``
    with ``required_fields`` (hard validation).
    """
    by_action: dict[str, list[str]] = {}
    warnings: list[str] = []
    for rule in rules:
        outcome = rule.check(record)
        if outcome is None and not rule.null_allowed:
            outcome = False
        if outcome is False:
            by_action.setdefault(rule.action, []).append(rule.name)
            if rule.action == ACTION_WARN:
                warnings.append(rule.name)
    failed = tuple(
        name for names in by_action.values() for name in names
    )
    failed_by_action = tuple(
        (action, tuple(by_action[action]))
        for action in (ACTION_FAIL, ACTION_QUARANTINE, ACTION_WARN)
        if action in by_action
    )
    if not _has_business_key(record) and "required_fields" not in failed:
        # Hard validation backstop: no business key, no valid row.
        failed = ("required_fields",) + failed
        names = list(
            dict.fromkeys(
                list(by_action.get(ACTION_QUARANTINE, [])) + ["required_fields"]
            )
        )
        by_action[ACTION_QUARANTINE] = names
        failed_by_action = tuple(
            (action, tuple(by_action[action]))
            for action in (ACTION_FAIL, ACTION_QUARANTINE, ACTION_WARN)
            if action in by_action
        )
    if ACTION_FAIL in by_action:
        disposition = DISPOSITION_FAILED
    elif ACTION_QUARANTINE in by_action:
        disposition = DISPOSITION_QUARANTINED
    elif ACTION_WARN in by_action:
        disposition = DISPOSITION_WARNED
    else:
        disposition = DISPOSITION_VALID
    return RecordEvaluation(
        record=record,
        failed_rules=failed,
        failed_by_action=failed_by_action,
        disposition=disposition,
        warnings=tuple(warnings),
    )


def summarize_evaluations(
    evaluations: list[RecordEvaluation],
    *,
    rule_set_version: str = RULE_SET_VERSION,
) -> EvaluationResult:
    """Aggregate per-record evaluations into sets + metrics.

    One input record yields at most one row in exactly one set — the
    business rows are never multiplied by the rule count.
    """
    result = EvaluationResult(rule_set_version=rule_set_version)
    result.evaluations = list(evaluations)
    rule_failures: dict[str, int] = {}
    rule_warnings: dict[str, int] = {}
    for evaluation in evaluations:
        for name in evaluation.failed_rules:
            rule_failures[name] = rule_failures.get(name, 0) + 1
        for name in evaluation.warnings:
            rule_warnings[name] = rule_warnings.get(name, 0) + 1
        if evaluation.disposition == DISPOSITION_VALID:
            result.valid.append(evaluation.record)
        elif evaluation.disposition == DISPOSITION_WARNED:
            result.warned.append(evaluation.record)
        elif evaluation.disposition == DISPOSITION_QUARANTINED:
            result.quarantined.append(evaluation.record)
        else:
            result.failed.append(evaluation.record)
    result.metrics = DQMetrics(
        evaluated_rows=len(evaluations),
        valid_rows=len(result.valid),
        warned_rows=len(result.warned),
        quarantined_rows=len(result.quarantined),
        failed_rows=len(result.failed),
        rule_failures=rule_failures,
        rule_warnings=rule_warnings,
    )
    return result


def evaluate_records(
    records: list[dict[str, Any]],
    rules: tuple[Rule, ...] | list[Rule],
    *,
    rule_set_version: str = RULE_SET_VERSION,
) -> EvaluationResult:
    """Evaluate a batch of record dicts against a rule list."""
    return summarize_evaluations(
        [evaluate_record(r, rules, rule_set_version=rule_set_version)
         for r in records],
        rule_set_version=rule_set_version,
    )


def apply_rules(
    records: list[dict[str, Any]],
    rules: tuple[Rule, ...] | list[Rule],
    *,
    rule_set_version: str = RULE_SET_VERSION,
) -> EvaluationResult:
    """Evaluate records against rules (DQ2 entrypoint).

    Returns an :class:`EvaluationResult` with the valid / warned /
    quarantined / failed sets plus deterministic metrics. Call
    :func:`raise_if_failed` after recording evidence if the failed set
    is non-empty.
    """
    return evaluate_records(
        records, rules, rule_set_version=rule_set_version
    )


def raise_if_failed(result: EvaluationResult) -> None:
    """Raise :class:`DataQualityError` if any record failed a ``fail``
    rule. Call only after evidence (quarantine rows, DQ metrics, gate
    result) has been recorded."""
    if not result.failed:
        return
    failed_rules: list[str] = []
    for evaluation in result.evaluations:
        if evaluation.disposition == DISPOSITION_FAILED:
            failed_rules.extend(evaluation.failed_for(ACTION_FAIL))
    raise DataQualityError(
        f"data-quality FAIL: {len(result.failed)} record(s) failed "
        f"fail-action rules: {sorted(set(failed_rules))}",
        rule_names=tuple(sorted(set(failed_rules))),
        failed_rows=len(result.failed),
    )


# ---------------------------------------------------------------------------
# Payload evaluation: shared parse + DQ entry (Silver path, review path)
# ---------------------------------------------------------------------------


def bar_to_record_dict(bar: BarRecord) -> dict[str, Any]:
    """Normalized record dict for rule evaluation from a parsed bar."""
    return {
        "symbol": bar.symbol,
        "bar_ts": bar.bar_ts,
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "volume": bar.volume,
    }


@dataclass
class PayloadEvaluation:
    """Outcome of evaluating one raw Kafka payload.

    Exactly one of ``bar`` / ``quarantine`` is set. ``record_evaluation``
    is always set: for parse failures it carries the mapped catalog
    rule names with the raw decoded object (or ``{}``) as the record.
    """

    bar: BarRecord | None
    quarantine: QuarantineRecord | None
    record_evaluation: RecordEvaluation
    warnings: tuple[str, ...] = ()
    failed_dq_rules: tuple[str, ...] = ()


def evaluate_payload(
    raw_value: bytes | bytearray | str,
    *,
    topic: str | None = None,
    partition: int | None = None,
    offset: int | None = None,
    kafka_timestamp: datetime | None = None,
    expected_symbol: str = "^AXJO",
    rules: tuple[Rule, ...] | list[Rule] | None = None,
    rule_set_version: str = RULE_SET_VERSION,
) -> PayloadEvaluation:
    """Parse one Kafka payload and evaluate it against the DQ rules.

    Shared by the Silver streaming path and quarantine review
    revalidation, so both enforce the same rules. Age is never checked
    here — lateness is routing (Phase 3), not invalidity.
    """
    active_rules = tuple(rules) if rules is not None else default_rules()
    raw_bytes = (
        bytes(raw_value)
        if isinstance(raw_value, (bytes, bytearray))
        else raw_value.encode("utf-8")
    )
    bar, bad = parse_record(
        raw_value,
        topic=topic,
        partition=partition,
        offset=offset,
        kafka_timestamp=kafka_timestamp,
        expected_symbol=expected_symbol,
    )
    if bad is not None:
        mapped = tuple(
            dict.fromkeys(
                PARSE_RULE_TO_DQ_RULE.get(rule_id, rule_id)
                for rule_id in bad.rule_ids
            )
        )
        try:
            decoded = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            decoded = {}
        record = decoded if isinstance(decoded, dict) else {}
        evaluation = RecordEvaluation(
            record=record,
            failed_rules=mapped,
            failed_by_action=((ACTION_QUARANTINE, mapped),),
            disposition=DISPOSITION_QUARANTINED,
            warnings=(),
        )
        return PayloadEvaluation(
            bar=None,
            quarantine=bad,
            record_evaluation=evaluation,
            warnings=(),
            failed_dq_rules=mapped,
        )
    assert bar is not None
    record = bar_to_record_dict(bar)
    evaluation = evaluate_record(
        record, active_rules, rule_set_version=rule_set_version
    )
    if evaluation.disposition in (
        DISPOSITION_QUARANTINED,
        DISPOSITION_FAILED,
    ):
        quarantine = QuarantineRecord(
            raw_value=raw_bytes,
            rule_ids=evaluation.failed_rules,
            error_details=(
                "DQ rule failure after parse: "
                + "; ".join(evaluation.failed_rules)
            ),
            topic=topic,
            partition=partition,
            offset=offset,
            kafka_timestamp=kafka_timestamp,
        )
        return PayloadEvaluation(
            bar=None,
            quarantine=quarantine,
            record_evaluation=evaluation,
            warnings=evaluation.warnings,
            failed_dq_rules=evaluation.failed_rules,
        )
    return PayloadEvaluation(
        bar=bar,
        quarantine=None,
        record_evaluation=evaluation,
        warnings=evaluation.warnings,
        failed_dq_rules=(),
    )


# ---------------------------------------------------------------------------
# Quarantine records (DQ3) and dq_results rows (DQ4)
# ---------------------------------------------------------------------------


def quarantine_row(
    record: QuarantineRecord,
    *,
    detected_at: datetime,
    status: str = QUARANTINE_NEW,
) -> dict[str, Any]:
    """ADR-005 §6.5 row dict for MERGE into ``ops.quarantine``."""
    return {
        "quarantine_id": record.quarantine_id,
        "topic": record.topic,
        "partition": record.partition,
        "offset": record.offset,
        "raw_value": record.raw_value,
        "failed_rules": list(record.rule_ids),
        "error_details": record.error_details,
        "detected_at": detected_at,
        "status": status,
        "reprocessed_at": None,
    }


def conflict_quarantine_record(
    *,
    symbol: str,
    bar_ts: datetime,
    open_: float,
    high: float,
    low: float,
    close: float,
    volume: int | None,
    topic: str,
    partition: int,
    offset: int,
    reason: str,
    kafka_timestamp: datetime | None = None,
) -> QuarantineRecord:
    """Quarantine record for an unresolved ADR-001 correction conflict.

    The original Kafka bytes are not available at resolution time, so
    ``raw_value`` is the candidate's canonical re-serialization; Kafka
    provenance (topic/partition/offset) is preserved. The conflict is
    recorded for review, never silently resolved by picking an offset.
    """
    canonical = json.dumps(
        {
            "symbol": symbol,
            "bar_ts": bar_ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "open": open_,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return QuarantineRecord(
        raw_value=canonical.encode("utf-8"),
        rule_ids=(RULE_CORRECTION_PRECEDENCE,),
        error_details=reason,
        topic=topic,
        partition=partition,
        offset=offset,
        kafka_timestamp=kafka_timestamp,
    )


def evaluation_id_for(
    *,
    dataset: str,
    batch_id: str | int | None,
    run_id: str | None,
    rule_name: str,
    rule_set_version: str = RULE_SET_VERSION,
) -> str:
    """Deterministic evaluation id (ADR-005 §6.6).

    Hashes dataset + batch + run + rule + rule-set version, so a replay
    replaces the same metrics row instead of double-counting.
    """
    raw = (
        f"dq|{dataset}|{batch_id}|{run_id}|{rule_name}|{rule_set_version}"
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def dq_result_rows(
    *,
    dataset: str,
    batch_id: str | int | None,
    run_id: str | None,
    rules: tuple[Rule, ...] | list[Rule],
    result: EvaluationResult,
    evaluated_at: datetime,
    rule_set_version: str = RULE_SET_VERSION,
) -> list[dict[str, Any]]:
    """One ADR-005 §6.6 row per evaluated rule (PASS rows included).

    ``failed_rows`` counts records failing the rule; ``rejected_rows``
    counts the distinct records that failed the rule AND were rejected
    (quarantined/failed dispositions) — warnings never reject.
    """
    rows: list[dict[str, Any]] = []
    for rule in rules:
        failed = result.metrics.rule_failures.get(rule.name, 0)
        rejected = sum(
            1
            for e in result.evaluations
            if rule.name in e.failed_rules
            and e.disposition
            in (DISPOSITION_QUARANTINED, DISPOSITION_FAILED)
        )
        if failed == 0:
            status = GATE_PASS
        elif rule.action == ACTION_WARN:
            status = "WARN"
        else:
            status = GATE_FAIL
        rows.append(
            {
                "evaluation_id": evaluation_id_for(
                    dataset=dataset,
                    batch_id=batch_id,
                    run_id=run_id,
                    rule_name=rule.name,
                    rule_set_version=rule_set_version,
                ),
                "run_id": run_id,
                "dataset": dataset,
                "rule_name": rule.name,
                "evaluated_rows": result.metrics.evaluated_rows,
                "failed_rows": failed,
                "rejected_rows": rejected,
                "evaluated_at": evaluated_at,
                "status": status,
            }
        )
    return rows


def quarantine_bad_rows(
    spark: Any,
    catalog: str,
    records: list[QuarantineRecord],
    *,
    detected_at: datetime,
) -> int:
    """Write rejected records to ``ops.quarantine`` (idempotent MERGE).

    Returns the number of rows written. Deferred ``ops`` import keeps
    this module free of Spark/Delta imports at module load.
    """
    from asx_index.ops import write_quarantine_rows

    if not records:
        return 0
    rows = [
        quarantine_row(r, detected_at=detected_at) for r in records
    ]
    write_quarantine_rows(spark, catalog, rows)
    return len(rows)


# ---------------------------------------------------------------------------
# Dataset-level checks (DQ5)
# ---------------------------------------------------------------------------


def check_unique_keys(
    rows: list[dict[str, Any]],
    key_fields: tuple[str, ...],
    rule_name: str,
) -> list[str]:
    """Fail-action uniqueness check. Returns failure messages (empty =
    pass). ``rule_name`` is only used by callers for attribution."""
    del rule_name  # attribution is the caller's job; kept for symmetry
    failures: list[str] = []
    seen: dict[tuple, int] = {}
    for i, row in enumerate(rows):
        key = tuple(row.get(f) for f in key_fields)
        if any(v is None for v in key):
            failures.append(f"row {i}: null key field in {key_fields}")
            continue
        if key in seen:
            failures.append(
                f"duplicate key {key} (rows {seen[key]} and {i})"
            )
        else:
            seen[key] = i
    return failures


def check_ohlc_values(
    rows: list[dict[str, Any]],
    ohlc_fields: tuple[str, str, str, str] = ("open", "high", "low", "close"),
) -> list[str]:
    """Fail-action OHLC check. Returns failure messages (empty = pass)."""
    failures: list[str] = []
    for i, row in enumerate(rows):
        values: dict[str, float] = {}
        for field_name in ohlc_fields:
            value = row.get(field_name)
            if value is None:
                failures.append(f"row {i}: null {field_name}")
                continue
            if isinstance(value, bool) or not isinstance(
                value, (int, float)
            ):
                failures.append(
                    f"row {i}: non-numeric {field_name}: {value!r}"
                )
                continue
            if not math.isfinite(float(value)):
                failures.append(f"row {i}: non-finite {field_name}")
                continue
            values[field_name] = float(value)
        if len(values) == len(ohlc_fields):
            open_v, high_v, low_v, close_v = (
                values["open"],
                values["high"],
                values["low"],
                values["close"],
            )
            if high_v < low_v:
                failures.append(f"row {i}: high < low")
            if not (low_v <= open_v <= high_v):
                failures.append(f"row {i}: open outside [low, high]")
            if not (low_v <= close_v <= high_v):
                failures.append(f"row {i}: close outside [low, high]")
    return failures


@dataclass(frozen=True)
class GateResult:
    """Outcome of the minimal Phase 3 candidate gate."""

    passed: bool
    failed_checks: tuple[str, ...] = ()


def check_candidate_gate(
    rows: list[dict],
    *,
    key_fields: tuple[str, ...] = ("symbol", "bar_ts"),
    ohlc_fields: tuple[str, str, str, str] = ("open", "high", "low", "close"),
) -> GateResult:
    """Minimal pre-publication gate for one Gold candidate.

    Checks: unique business keys, required key fields non-null, and —
    when OHLC fields are present — finite values with high >= low and
    open/close within [low, high]. An empty candidate passes (nothing
    to publish). Returns a FAIL result instead of raising; callers
    block the target write and cursor advance on FAIL.
    """
    failed: list[str] = []
    failed.extend(check_unique_keys(rows, key_fields, "unique_key"))
    if ohlc_fields:
        failed.extend(check_ohlc_values(rows, ohlc_fields))
    return GateResult(passed=not failed, failed_checks=tuple(failed))


def check_fact_consistency(
    fact_rows: list[dict[str, Any]],
    silver_bars: list[BarRecord],
) -> list[str]:
    """Every Gold fact row must match its Silver bar on OHLCV."""
    failures: list[str] = []
    by_key = {(b.symbol, b.bar_ts): b for b in silver_bars}
    for row in fact_rows:
        key = (row.get("symbol"), row.get("bar_ts"))
        bar = by_key.get(key)  # type: ignore[arg-type]
        if bar is None:
            failures.append(f"fact row {key} has no Silver bar")
            continue
        for field_name in ("open", "high", "low", "close", "volume"):
            if row.get(field_name) != getattr(bar, field_name):
                failures.append(
                    f"fact row {key}: {field_name} {row.get(field_name)!r} "
                    f"!= Silver {getattr(bar, field_name)!r}"
                )
    return failures


def check_daily_consistency(
    daily_rows: list[dict[str, Any]],
    silver_bars: list[BarRecord],
) -> list[str]:
    """Daily rows must match Silver recomputation exactly, including
    the nullable-volume policy (volume NULL iff any contributing volume
    is NULL) and bar counts."""
    from asx_index.tables import compute_daily_aggregate

    failures: list[str] = []
    grouped: dict[tuple[str, Any], list[BarRecord]] = {}
    for bar in silver_bars:
        grouped.setdefault((bar.symbol, bar.trading_date), []).append(bar)
    for row in daily_rows:
        key = (row.get("symbol"), row.get("trading_date"))
        bars = grouped.get(key)  # type: ignore[arg-type]
        if not bars:
            failures.append(f"daily row {key} has no Silver bars")
            continue
        expected = compute_daily_aggregate(key[0], key[1], bars)  # type: ignore[arg-type]
        assert expected is not None
        for field_name in (
            "open",
            "high",
            "low",
            "close",
            "volume",
            "volume_data_complete",
            "bar_count",
        ):
            if row.get(field_name) != getattr(expected, field_name):
                failures.append(
                    f"daily row {key}: {field_name} "
                    f"{row.get(field_name)!r} != Silver "
                    f"{getattr(expected, field_name)!r}"
                )
    return failures


def check_ma_consistency(
    ma_rows: list[dict[str, Any]],
    silver_bars: list[BarRecord],
) -> list[str]:
    """MA rows must match the shared recomputation exactly, including
    NULL warm-up rows (never partial averages)."""
    from asx_index.tables import compute_moving_averages

    failures: list[str] = []
    expected = {
        (r.symbol, r.bar_ts): r for r in compute_moving_averages(silver_bars)
    }
    for row in ma_rows:
        key = (row.get("symbol"), row.get("bar_ts"))
        exp = expected.get(key)  # type: ignore[arg-type]
        if exp is None:
            failures.append(f"MA row {key} has no Silver bar")
            continue
        for field_name in ("ma5", "ma20"):
            if row.get(field_name) != getattr(exp, field_name):
                failures.append(
                    f"MA row {key}: {field_name} "
                    f"{row.get(field_name)!r} != recomputed "
                    f"{getattr(exp, field_name)!r}"
                )
    return failures


def check_correction_precedence(candidate: Any, accepted: Any | None) -> tuple[bool, str]:
    """Candidate-level ADR-001 check for one candidate vs the accepted
    Silver row. Returns ``(ok, reason)``; ``ok=False`` means the
    candidate must go to conflict review, never be silently resolved.

    Delegates to the single resolution implementation in ``tables``
    (no second transformation path).
    """
    from asx_index.tables import (
        RESOLUTION_CONFLICT,
        resolve_against_accepted,
    )

    resolution = resolve_against_accepted(candidate, accepted)
    if resolution == RESOLUTION_CONFLICT:
        return False, (
            "changed values for the same business key across different "
            "Kafka partitions; offsets are incomparable (ADR-001)"
        )
    return True, f"resolution={resolution}"


# ---------------------------------------------------------------------------
# Version-bound Gold gate (DQ6)
# ---------------------------------------------------------------------------


def candidate_fingerprint(rows: list[dict]) -> str:
    """Deterministic fingerprint of a candidate's content (sorted keys)."""
    canonical = json.dumps(rows, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def gate_id_for(
    consumer: str, version_start: int, version_end: int, fingerprint: str
) -> str:
    """Deterministic gate id: consumer + CDF range + candidate fingerprint.

    Alias ``gate_candidate_id`` (the Phase 3 name) is kept for
    backwards compatibility — both names refer to this function.
    """
    raw = f"{consumer}:{version_start}:{version_end}:{fingerprint}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


# Phase 3 name for ``gate_id_for``; ``asx_index.tables`` re-exports it.
gate_candidate_id = gate_id_for


@dataclass(frozen=True)
class GateDecision:
    """A version-bound gate decision (ADR-005 §6.7).

    ``status`` is PASS, FAIL or ERROR. FAIL and ERROR both block the
    target write and the cursor advance. A decision is valid only for
    its exact ``(consumer, version_start, version_end, candidate_id)``.
    """

    consumer: str
    version_start: int
    version_end: int
    candidate_id: str
    gate_id: str
    status: str
    failed_rules: tuple[str, ...] = ()
    failed_checks: tuple[str, ...] = ()
    evaluated_at: datetime | None = None


def evaluate_gold_gate(
    consumer: str,
    version_start: int,
    version_end: int,
    candidate_rows: list[dict[str, Any]],
    *,
    silver_bars: list[BarRecord] | None = None,
    rule_set_version: str = RULE_SET_VERSION,
    evaluated_at: datetime | None = None,
) -> GateDecision:
    """Evaluate a Gold candidate gate (pure).

    Checks per consumer (all ``fail`` action):
    - ``gold_fact``: unique (symbol, bar_ts) + finite/ordered OHLC.
    - ``gold_daily``: unique (symbol, trading_date) + daily consistency
      against the Silver bars (requires ``silver_bars``).
    - ``gold_ma``: unique (symbol, bar_ts) + MA consistency against the
      Silver bars (requires ``silver_bars``).
    An empty candidate passes (nothing to publish). A missing validation
    input, an unknown consumer or an evaluation exception is ERROR —
    never a silent pass. ``rule_set_version`` is recorded in the gate
    id inputs only through the candidate fingerprint; the caller
    persists it via the gate row's run context.
    """
    del rule_set_version  # recorded by the caller in the gate row context
    fingerprint = candidate_fingerprint(candidate_rows)
    gate_id = gate_id_for(consumer, version_start, version_end, fingerprint)
    failed_rules: list[str] = []
    failed_checks: list[str] = []

    def _fail(rule: str, checks: list[str]) -> None:
        if checks:
            failed_rules.append(rule)
            failed_checks.extend(checks)

    try:
        if consumer not in GOLD_CONSUMERS:
            return GateDecision(
                consumer=consumer,
                version_start=version_start,
                version_end=version_end,
                candidate_id=fingerprint,
                gate_id=gate_id,
                status=GATE_ERROR,
                failed_rules=("unknown_consumer",),
                failed_checks=(f"unknown Gold consumer: {consumer!r}",),
                evaluated_at=evaluated_at or datetime.now(UTC),
            )
        if consumer == "gold_fact":
            _fail(
                RULE_GOLD_FACT_UNIQUE_KEY,
                check_unique_keys(
                    candidate_rows, ("symbol", "bar_ts"), RULE_GOLD_FACT_UNIQUE_KEY
                ),
            )
            _fail("ohlc_finite", check_ohlc_values(candidate_rows))
            if silver_bars is not None:
                _fail(
                    "gold_fact_consistency",
                    check_fact_consistency(candidate_rows, silver_bars),
                )
        elif consumer == "gold_daily":
            _fail(
                RULE_GOLD_DAILY_UNIQUE_KEY,
                check_unique_keys(
                    candidate_rows,
                    ("symbol", "trading_date"),
                    RULE_GOLD_DAILY_UNIQUE_KEY,
                ),
            )
            _fail("ohlc_finite", check_ohlc_values(candidate_rows))
            if not candidate_rows:
                pass
            elif not silver_bars:
                return GateDecision(
                    consumer=consumer,
                    version_start=version_start,
                    version_end=version_end,
                    candidate_id=fingerprint,
                    gate_id=gate_id,
                    status=GATE_ERROR,
                    failed_rules=(RULE_GOLD_DAILY_CONSISTENCY,),
                    failed_checks=(
                        ("cannot validate daily candidate: no Silver bars "
                        "provided for consistency check"),
                    ),
                    evaluated_at=evaluated_at or datetime.now(UTC),
                )
            else:
                _fail(
                    RULE_GOLD_DAILY_CONSISTENCY,
                    check_daily_consistency(candidate_rows, silver_bars),
                )
        else:  # gold_ma
            _fail(
                RULE_GOLD_MA_UNIQUE_KEY,
                check_unique_keys(
                    candidate_rows, ("symbol", "bar_ts"), RULE_GOLD_MA_UNIQUE_KEY
                ),
            )
            if not candidate_rows:
                pass
            elif not silver_bars:
                return GateDecision(
                    consumer=consumer,
                    version_start=version_start,
                    version_end=version_end,
                    candidate_id=fingerprint,
                    gate_id=gate_id,
                    status=GATE_ERROR,
                    failed_rules=(RULE_MA_CONSISTENCY,),
                    failed_checks=(
                        ("cannot validate MA candidate: no Silver bars "
                        "provided for consistency check"),
                    ),
                    evaluated_at=evaluated_at or datetime.now(UTC),
                )
            else:
                _fail(
                    RULE_MA_CONSISTENCY,
                    check_ma_consistency(candidate_rows, silver_bars),
                )
    except Exception as exc:  # noqa: BLE001 - gate errors must be ERROR, not raised
        return GateDecision(
            consumer=consumer,
            version_start=version_start,
            version_end=version_end,
            candidate_id=fingerprint,
            gate_id=gate_id,
            status=GATE_ERROR,
            failed_rules=("evaluation_error",),
            failed_checks=(f"gate evaluation error: {exc}",),
            evaluated_at=evaluated_at or datetime.now(UTC),
        )
    status = GATE_FAIL if failed_checks else GATE_PASS
    return GateDecision(
        consumer=consumer,
        version_start=version_start,
        version_end=version_end,
        candidate_id=fingerprint,
        gate_id=gate_id,
        status=status,
        failed_rules=tuple(dict.fromkeys(failed_rules)),
        failed_checks=tuple(failed_checks),
        evaluated_at=evaluated_at or datetime.now(UTC),
    )


def require_gate_pass(decision: GateDecision) -> None:
    """Raise :class:`DataQualityError` unless the decision is PASS.

    Call after persisting the gate result. FAIL/ERROR blocks the target
    write and the cursor advance.
    """
    if decision.status == GATE_PASS:
        return
    raise DataQualityError(
        f"DQ gate {decision.status} for {decision.consumer} "
        f"versions {decision.version_start}..{decision.version_end}: "
        f"{'; '.join(decision.failed_checks)}",
        rule_names=decision.failed_rules,
        details=f"gate_id={decision.gate_id}",
    )


# ---------------------------------------------------------------------------
# Quarantine review revalidation (DQ7)
# ---------------------------------------------------------------------------


@dataclass
class RevalidationOutcome:
    """Outcome of revalidating one quarantined record through the shared
    parse/DQ path. Age is never a rejection reason."""

    bar: BarRecord | None
    quarantine: QuarantineRecord | None
    disposition: str  # "reprocessable" | "still_invalid" | "historical_pending" | "conflict"
    warnings: tuple[str, ...] = ()
    classification: Any | None = None  # tables.ArrivalClassification
    note: str = ""


def revalidate_quarantine_record(
    raw_value: bytes | bytearray | str,
    *,
    topic: str | None = None,
    partition: int | None = None,
    offset: int | None = None,
    kafka_timestamp: datetime | None = None,
    arrival_ts: datetime | None = None,
    expected_symbol: str = "^AXJO",
    approved_override: bool = False,
    replay_run_id: str | None = None,
    rules: tuple[Rule, ...] | list[Rule] | None = None,
    rule_set_version: str = RULE_SET_VERSION,
    accepted: Any | None = None,
) -> RevalidationOutcome:
    """Revalidate one quarantined payload with the current rules.

    Same parse + DQ rules as the Silver path (no second path, no
    age-only rejection). A still-invalid record stays quarantined; a
    valid record is ``reprocessable`` (or ``historical_pending`` when
    it is older than 24h and no approved override applies — it routes
    to a historical work item, not back to quarantine). When the
    current Silver row for the key is passed as ``accepted``, the
    ADR-001 correction precedence is checked too: a cross-partition
    conflict returns ``conflict`` and must be resolved by a human,
    never silently reprocessed. A record quarantined for
    ``correction_precedence`` returns ``conflict``; the caller
    resolves it against current Silver state.
    """
    from asx_index.tables import HISTORICAL_PENDING, classify_arrival

    if isinstance(raw_value, (bytes, bytearray)):
        raw_bytes = bytes(raw_value)
    else:
        raw_bytes = raw_value.encode("utf-8")
    # Conflict records carry the canonical re-serialization; re-parse
    # them the same way — the resolution decision needs current Silver.
    evaluation = evaluate_payload(
        raw_bytes,
        topic=topic,
        partition=partition,
        offset=offset,
        kafka_timestamp=kafka_timestamp,
        expected_symbol=expected_symbol,
        rules=rules,
        rule_set_version=rule_set_version,
    )
    if evaluation.quarantine is not None:
        if RULE_CORRECTION_PRECEDENCE in evaluation.quarantine.rule_ids:
            return RevalidationOutcome(
                bar=None,
                quarantine=evaluation.quarantine,
                disposition="conflict",
                warnings=evaluation.warnings,
                note="unresolved ADR-001 correction conflict; resolve "
                "against current Silver state",
            )
        return RevalidationOutcome(
            bar=None,
            quarantine=evaluation.quarantine,
            disposition="still_invalid",
            warnings=evaluation.warnings,
            note="still invalid under the current rules",
        )
    assert evaluation.bar is not None
    bar = evaluation.bar
    if accepted is not None:
        # ADR-001: a cross-partition correction conflict must be
        # resolved by a human — never silently reprocessed, even when
        # the payload itself is valid. (An approved Yahoo override
        # bypasses the offset guard only, via
        # resolve_against_accepted; an approved override on its own
        # bypasses age routing only — audit H1.)
        candidate = candidate_from_bar(
            bar,
            topic=topic or "",
            partition=partition or 0,
            offset=offset or 0,
            kafka_timestamp=kafka_timestamp,
            approved_override=approved_override,
            replay_run_id=replay_run_id,
        )
        ok, reason = check_correction_precedence(candidate, accepted)
        if not ok:
            return RevalidationOutcome(
                bar=bar,
                quarantine=None,
                disposition="conflict",
                warnings=evaluation.warnings,
                note=reason,
            )
    arrival = arrival_ts or kafka_timestamp
    if arrival is None:
        return RevalidationOutcome(
            bar=bar,
            quarantine=None,
            disposition="reprocessable",
            warnings=evaluation.warnings,
            note="valid; arrival unknown so no age routing applied",
        )
    classification = classify_arrival(bar.bar_ts, arrival)
    if (
        classification.category == HISTORICAL_PENDING
        and not approved_override
    ):
        return RevalidationOutcome(
            bar=bar,
            quarantine=None,
            disposition="historical_pending",
            warnings=evaluation.warnings,
            classification=classification,
            note="valid but older than 24h; routes to a historical "
            "work item, not back to quarantine",
        )
    return RevalidationOutcome(
        bar=bar,
        quarantine=None,
        disposition="reprocessable",
        warnings=evaluation.warnings,
        classification=classification,
        note="valid under the current rules"
        + ("; approved Historical Backfill override applies"
           if approved_override else ""),
    )


def candidate_from_bar(
    bar: BarRecord,
    *,
    topic: str,
    partition: int,
    offset: int,
    kafka_timestamp: datetime | None = None,
    approved_override: bool = False,
    replay_run_id: str | None = None,
) -> Any:
    """Build a SilverCandidate from a revalidated bar (review path)."""
    from asx_index.tables import SilverCandidate, is_yahoo_override

    return SilverCandidate(
        symbol=bar.symbol,
        bar_ts=bar.bar_ts,
        open=bar.open,
        high=bar.high,
        low=bar.low,
        close=bar.close,
        volume=bar.volume,
        topic=topic,
        partition=partition,
        offset=offset,
        kafka_timestamp=kafka_timestamp,
        ingestion_mode=bar.ingestion_mode,
        approved_override=approved_override,
        replay_run_id=replay_run_id,
        # Durable approved-Yahoo-override marker (audit H1): set only
        # for a Yahoo-override row, so the Silver row records it.
        override_replay_id=(
            replay_run_id
            if is_yahoo_override(topic, offset, approved_override)
            else None
        ),
    )
