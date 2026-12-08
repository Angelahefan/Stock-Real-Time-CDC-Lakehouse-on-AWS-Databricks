"""Data-quality rules: Rule(name, condition, action), quarantine, metrics.

Phase 1: interface stub only. Implemented in Phase 4 (Data Quality).
Actions are limited to "quarantine" / "warn" / "fail".
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Rule:
    """A data-quality rule. Implemented in Phase 4."""

    name: str
    condition: str
    action: str  # "quarantine" | "warn" | "fail"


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
