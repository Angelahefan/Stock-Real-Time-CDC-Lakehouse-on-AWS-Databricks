"""Integration test — Error Handling and Recovery on Databricks
(Phase 5, EH1–EH8).

Opt-in: set ``ASX_DATABRICKS_RECOVERY_INTEGRATION=1`` and run on
Databricks (dev workspace, dev bundle deployed, Phase 7) against an
isolated test catalog (default ``asx_recovery_test`` — never the
formal ``asx_dev`` catalog). It must never pollute formal dev
tables, reset a shared checkpoint, or inject unlabeled synthetic
records into business tables.

Planned assertions (Phase 5), run on Databricks when unblocked:
- Error taxonomy / retries (EH2): a transient Delta
  ``ConcurrentAppend`` conflict during a Silver MERGE is retried
  (5 total attempts) and succeeds; a permanent schema error fails
  fast on the first attempt; a failed ``ops.pipeline_runs`` write
  never masks the original exception; no log line or pipeline_runs
  row contains a token, password or URL credential.
- Restart safety (EH3): re-running the Silver foreachBatch with the
  same batch id is a no-op (idempotent MERGE, deterministic DQ
  evaluation ids); a valid >24h bar creates exactly one historical
  work item on repeated runs; Silver contains no
  ``.withWatermark()`` rejection.
- Backfill (EH4): ``ops/backfill_replay.py --dry-run`` for a Yahoo
  interval prints the plan and writes nothing; ``--execute`` without
  ``--incident-id`` exits 2; an approved execute replays the
  interval into Silver (approved override only) and recomputes
  fact/daily/MA with a PASS gate per consumer; a second execute of
  the same interval lands in the same state; a replay-mode bar
  without approval is stale against the accepted row.
- Checkpoint recovery (EH5): ``ops/checkpoint_recovery.py``
  dry-run verifies Kafka/Bronze coverage and prints the plan;
  ``--execute`` without ``--approve`` exits 2; the rebuilt stream
  uses a new isolated checkpoint path and the old path is untouched.
- CDF / partial Gold write (EH6): kill the Gold fact job between
  the target write and the cursor update, re-run the consumer —
  it re-reads the uncommitted CDF range, recomputes idempotently
  and advances the cursor exactly once; a corrected historical bar
  updates fact, the affected Sydney day and up to 19 following MA20
  rows; a DQ gate failure and a CDF retention gap both leave the
  cursor unmoved.
- Restore (EH7): ``ops/rollback_restore.py --dry-run`` prints the
  DESCRIBE HISTORY impact analysis and writes nothing; an approved
  restore with writers paused restores Silver to the target
  version, Gold CDF consumers pick it up on their next run, and the
  rollback-of-rollback plan (restore to the pre-restore version)
  is recorded.
- Runbook evidence (EH8): one approved backfill and one restore
  are recorded end-to-end in ``ops.pipeline_runs`` with run ids,
  attempt ids and sanitized error messages.

Blocked here (recorded, not passed): no Databricks workspace/CLI
access on this VM, no live broker for the end-to-end trace.
"""

from __future__ import annotations

import os

import pytest

if os.environ.get("ASX_DATABRICKS_RECOVERY_INTEGRATION") != "1":
    pytestmark = pytest.mark.skip(
        reason="Set ASX_DATABRICKS_RECOVERY_INTEGRATION=1 to run the "
        "Databricks recovery integration test (dev workspace + "
        "deployed dev bundle)"
    )


def test_recovery_on_databricks() -> None:
    """Runs only on Databricks; see the module docstring for the plan."""
    raise AssertionError("unreachable — opt-in Databricks test, not run here")
