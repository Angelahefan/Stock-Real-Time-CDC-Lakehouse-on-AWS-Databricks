"""Integration test — Data Quality on Databricks (Phase 4, DQ1–DQ8).

Opt-in: set ``ASX_DATABRICKS_DQ_INTEGRATION=1`` and run on Databricks
(dev workspace, dev bundle deployed, Phase 7) against an isolated
test catalog (default ``asx_dq_test`` — never the formal ``asx_dev``
catalog). It must never pollute formal dev tables, reset a shared
checkpoint, or inject unlabeled synthetic records into business
tables.

Planned assertions (Phase 4), run on Databricks when unblocked:
- ``ops.ensure_dq_tables`` creates ``ops.quarantine``,
  ``ops.dq_results`` and ``ops.dq_gate_results`` with the ADR-005
  §6.5–6.7 columns.
- Silver: a mixed micro-batch (valid bars, a null-volume bar, a
  high<low bar, malformed JSON) lands valid rows in Silver, warns
  (never quarantines) the null-volume bar, quarantines the bad rows
  with deterministic ids and raw Kafka provenance, and writes one
  ``ops.dq_results`` row per rule (PASS rows included) with a replay
  replacing — never double-counting — the metrics.
- A valid bar older than 24h creates a historical work item, not a
  quarantine row, for age alone.
- Gold gate: ``prepare_gold_candidate`` + ``publish_gold_candidate``
  write a PASS gate row with ``published_at`` set and advance the
  consumer cursor; a duplicate-key candidate FAILs, the target write
  and cursor advance are both blocked, and the FAIL gate row is
  persisted; an old PASS gate id cannot authorize a new candidate
  (different fingerprint / version range).
- Gold daily/MA gates pass on consistent recomputation and FAIL on a
  tampered daily close / MA value.
- Quarantine review: ``ops/quarantine_review.py --dry-run`` changes
  nothing; a real run reprocesses a fixed record into Silver
  (``REPROCESSED``), routes a valid >24h record to a work item
  (``REVIEWED``), leaves a still-invalid record ``NEW``, and with
  ``--reprocess-approved`` reprocesses the approved >24h record.
- ``ops/dq_gate.py`` exits 0 on PASS and 1 on FAIL for a given
  consumer + CDF version range.

Blocked here (recorded, not passed): no Databricks workspace/CLI
access on this VM, no live broker for the end-to-end trace.
"""

from __future__ import annotations

import os

import pytest

if os.environ.get("ASX_DATABRICKS_DQ_INTEGRATION") != "1":
    pytestmark = pytest.mark.skip(
        reason="Set ASX_DATABRICKS_DQ_INTEGRATION=1 to run the Databricks "
        "DQ integration test (dev workspace + deployed dev bundle)"
    )


def test_data_quality_on_databricks() -> None:
    """Runs only on Databricks; see the module docstring for the plan."""
    raise AssertionError("unreachable — opt-in Databricks test, not run here")
