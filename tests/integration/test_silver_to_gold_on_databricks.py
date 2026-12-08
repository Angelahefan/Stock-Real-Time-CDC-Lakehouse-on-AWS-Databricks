"""Integration test skeleton — Silver -> Gold on Databricks.

Skipped in Phase 1: execution is deferred until the dev bundle / job is
available (Phase 3 / Phase 7). It must run against isolated test data in a
dedicated test schema, with cleanup, and must never pollute formal dev tables.

Planned assertions (Phase 3): row counts, unique (symbol, bar_ts) keys,
incremental idempotency, CDF cursor advance, MA warm-up values.
"""

import pytest

pytestmark = pytest.mark.skip(
    reason="Deferred to Phase 3/7: requires a Databricks dev workspace and "
    "isolated test data"
)


def test_silver_to_gold_on_databricks() -> None:
    raise AssertionError("unreachable — skipped skeleton")
