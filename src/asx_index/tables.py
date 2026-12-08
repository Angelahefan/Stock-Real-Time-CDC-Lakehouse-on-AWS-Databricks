"""Table creation, MERGE helpers and CDF cursor helpers.

Phase 1: interface stub only. Implemented in Phase 3 (Transformation).
"""

from __future__ import annotations

from typing import Any


def ensure_tables(spark: Any, catalog: str) -> None:
    """Create Bronze / Silver / Gold / Ops tables if they do not exist.

    Raises NotImplementedError until Phase 3 implements it.
    """
    raise NotImplementedError("ensure_tables is implemented in Phase 3")


def merge_silver(batch_df: Any, catalog: str) -> None:
    """Idempotently MERGE one micro-batch into Silver.

    Raises NotImplementedError until Phase 3 implements it.
    """
    raise NotImplementedError("merge_silver is implemented in Phase 3")


def get_cdf_cursor(spark: Any, consumer_name: str) -> int:
    """Return the last committed CDF version for a Gold consumer.

    Raises NotImplementedError until Phase 3 implements it.
    """
    raise NotImplementedError("get_cdf_cursor is implemented in Phase 3")
