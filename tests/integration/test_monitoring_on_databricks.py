"""Integration test — Monitoring, Integrity and Reconciliation on
Databricks (Phase 6, M1–M8).

Opt-in: set ``ASX_DATABRICKS_MONITORING_INTEGRATION=1`` and run on
Databricks (dev workspace, dev bundle deployed, Phase 7) against an
isolated test catalog (default ``asx_monitoring_test`` — never the
formal ``asx_dev`` catalog). It must never pollute formal dev
tables, reset a shared checkpoint, or inject unlabeled synthetic
records into business tables.

Planned assertions (Phase 6), run on Databricks when unblocked:
- Ops contracts (M1): ``ops.freshness_results``,
  ``ops.integrity_results``, ``ops.reconciliation_results`` and
  ``ops.alerts`` exist in the test catalog with the ADR-005
  contracts; ``ops.pipeline_runs`` is Phase 5-owned and is only
  written to, never recreated; no additional permanent Ops table is
  created by the monitoring jobs.
- Run logging (M2): a freshness run writes a ``pipeline_runs`` row
  with run/attempt ids, duration, row counts and a terminal status;
  a deliberately failing ``log_run`` call (e.g. a missing table)
  never masks the original exception — the check still fails
  visibly and the error is the check's error.
- Freshness (M3): during a live Sydney session a Silver check with a
  bar from the last 5 minutes is FRESH; after the session closes the
  same check is NOT_APPLICABLE (never STALE); a Silver check with
  the latest bar 20 minutes old during the session is STALE with
  event lag ~20m and a distinct ingestion lag; the SLA targets read
  are Silver 5m / Gold fact 120m from ``config/data_slas.json``.
- Integrity (M4): a Bronze partition with a deliberately skipped
  offset inside the retained range is FAIL with the missing offset
  listed; the same gap below the Kafka retention bound is reported
  as ambiguous, not a confirmed loss; a duplicated Silver business
  key is FAIL; a Gold consumer whose cursor is caught up with no new
  input is PASS (no false stall alarm); a consumer 90 minutes
  behind with no progress is FAIL; a corrected bar verified against
  fact/daily/MA (up to 19 following MA20 rows) is PASS, and a
  deliberately stale fact row is FAIL with a
  GOLD_CORRECTION_INCOMPLETE alert.
- EOD reconciliation (M5): for the most recent completed session,
  a complete Silver day is OK; removing one bar's Silver row (test
  catalog only) makes it GAP, and a dry-run recon records the GAP
  with a validated replay plan and performs no writes; an approved
  execute (incident id, test catalog) replays the bar and the
  follow-up recon is BACKFILLED only after Silver and Gold both
  verify; a date older than 5 days is GAP with no replay.
- Alerts (M6): raising the same SILVER_STALE alert twice within 24h
  updates one row (occurrence_count 2, first_seen_at unchanged);
  after the window a new incident row appears; no alert ever
  executes a backfill — the backfill job remains manual.
- Jobs (M7): the dev monitoring job runs on its Australia/Sydney
  schedule without overlapping runs (max_concurrent_runs 1); the
  EOD job runs after close; ``fully_published_version`` is
  NOT_READY until all three Gold consumers have committed.
"""

from __future__ import annotations

import os

import pytest

if os.environ.get("ASX_DATABRICKS_MONITORING_INTEGRATION") != "1":
    pytestmark = pytest.mark.skip(
        reason="Set ASX_DATABRICKS_MONITORING_INTEGRATION=1 to run the "
        "Databricks monitoring integration test (dev workspace + "
        "deployed dev bundle)"
    )


def test_monitoring_on_databricks() -> None:
    """Runs only on Databricks; see the module docstring for the plan."""
    raise AssertionError("unreachable — opt-in Databricks test, not run here")
