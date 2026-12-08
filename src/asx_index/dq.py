"""Data-quality rules: Rule(name, condition, action), quarantine, metrics.

Phase 3: only the minimal pre-publication candidate gate used by the
Gold CDF consumers (unique keys, required fields, finite/ordered OHLC).
The full rule engine (``apply_rules``, ``quarantine_bad_rows``) is
implemented in Phase 4 (Data Quality).
Actions are limited to "quarantine" / "warn" / "fail".
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Rule:
    """A data-quality rule. Implemented in Phase 4."""

    name: str
    condition: str
    action: str  # "quarantine" | "warn" | "fail"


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
    seen: set[tuple] = set()
    for i, row in enumerate(rows):
        key = tuple(row.get(f) for f in key_fields)
        if any(v is None for v in key):
            failed.append(f"row {i}: null key field in {key_fields}")
            continue
        if key in seen:
            failed.append(f"duplicate key {key}")
        seen.add(key)
        if not ohlc_fields:
            continue
        values = {}
        for field_name in ohlc_fields:
            value = row.get(field_name)
            if value is None:
                failed.append(f"row {i}: null {field_name}")
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                failed.append(f"row {i}: non-numeric {field_name}: {value!r}")
                continue
            if not math.isfinite(float(value)):
                failed.append(f"row {i}: non-finite {field_name}")
                continue
            values[field_name] = float(value)
        if not ohlc_fields:
            continue
        if len(values) == len(ohlc_fields):
            open_v, high_v, low_v, close_v = (
                values["open"],
                values["high"],
                values["low"],
                values["close"],
            )
            if high_v < low_v:
                failed.append(f"row {i}: high < low")
            if not (low_v <= open_v <= high_v):
                failed.append(f"row {i}: open outside [low, high]")
            if not (low_v <= close_v <= high_v):
                failed.append(f"row {i}: close outside [low, high]")
    return GateResult(passed=not failed, failed_checks=tuple(failed))


def apply_rules(df: Any, rules: list[Rule]) -> tuple[Any, Any]:
    """Split a DataFrame into (valid_rows, rejected_rows).

    Raises NotImplementedError until Phase 4 implements it.
    """
    raise NotImplementedError("apply_rules is implemented in Phase 4")


def quarantine_bad_rows(df: Any, catalog: str, batch_id: int) -> None:
    """Write rejected rows to ops.quarantine.

    Raises NotImplementedError until Phase 4 implements it.
    """
    raise NotImplementedError("quarantine_bad_rows is implemented in Phase 4")
