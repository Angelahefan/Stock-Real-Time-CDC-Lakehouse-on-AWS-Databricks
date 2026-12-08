"""Dedup test scaffold — explicitly skipped, not a fake passing implementation.

Reason: cross-batch deduplication (dropDuplicates + idempotent Delta MERGE on
symbol + bar_ts) is implemented in Phase 3 (Transformation). These tests will
cover same-batch duplicates, cross-batch duplicates, replay and late bars.
"""

import pytest

pytestmark = pytest.mark.skip(
    reason="Dedup is implemented in Phase 3; no fake passing tests in Phase 1"
)


def test_dedup_placeholder() -> None:
    raise AssertionError("unreachable — skipped scaffold")
