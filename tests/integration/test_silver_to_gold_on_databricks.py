"""Integration test skeleton — Silver -> Gold on Databricks (Phase 3).

Skipped here: execution requires a Databricks dev workspace, the dev
bundle deployed (Phase 7), a reachable Kafka broker, and isolated test
data in a dedicated test schema. It must never pollute formal dev
tables, reset a shared checkpoint, or inject unlabeled synthetic
records into business tables.

Planned assertions (Phase 3 T8), run on Databricks when unblocked:
- a controlled test Kafka record traces Bronze -> Silver -> Gold;
- exactly 30m is normal, >30m <=24h auto-corrects, >24h creates a
  historical work item (not age-only quarantine);
- duplicate/replay is a no-op; newer-offset changed values update
  Silver; older-offset replay does not reverse them;
- an approved historical replay updates Silver/Gold and is repeatable;
- CDF cursor advances only after each consumer's target write + gate;
  a crash between Gold write and cursor update is safely repeatable;
- Gold fact/daily/MA reflect corrections; MA warm-up 4/5/19/20 holds;
- unique (symbol, bar_ts) keys hold in Silver and Gold fact.

Blocked here (recorded, not passed): no Databricks workspace/CLI
access on this VM, no live broker for the end-to-end trace.
"""

import pytest

pytestmark = pytest.mark.skip(
    reason="Blocked: requires a Databricks dev workspace + deployed dev "
    "bundle (Phase 7) and a reachable broker; not runnable on this VM"
)


def test_silver_to_gold_on_databricks() -> None:
    raise AssertionError("unreachable — skipped skeleton")
