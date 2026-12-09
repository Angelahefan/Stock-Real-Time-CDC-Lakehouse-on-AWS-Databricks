"""Phase 5 audit M2: the three ops entrypoints need unit tests.

Calls each ``main()`` with a fake Spark (records SQL, answers canned
queries) in the style of ``test_quarantine_review.py``. Verifies the
argparse wiring and adapter kwargs by test, not inspection:
- backfill_replay: dry-run prints the plan + conflict preview and
  writes nothing; --execute without an incident id exits 2; the
  execute path calls the fake source/merge/gold and records run rows.
- checkpoint_recovery: dry-run prints the plan and writes nothing;
  an existing new checkpoint path is rejected; execute records the
  approved plan.
- rollback_restore: analysis-only writes nothing; execute requires
  approval + paused writers; approved execute issues RESTORE and
  records the run.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ops"))

import backfill_replay
import checkpoint_recovery
import rollback_restore

from asx_index.recovery import SourceRead

START = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
END = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)


class _FakeRow(dict):
    """A row supporting both [0] and ["column"] access."""

    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)


class _FakeQueryResult:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class _FakeSpark:
    """Records SQL; answers DESCRIBE HISTORY and pipeline_runs reads."""

    def __init__(self, history_versions=(5, 6, 7, 8)) -> None:
        self.sql_calls: list[str] = []
        self.history_versions = history_versions

    def sql(self, query: str):
        self.sql_calls.append(query)
        if "DESCRIBE HISTORY" in query:
            return _FakeQueryResult(
                [_FakeRow({"version": v}) for v in self.history_versions]
            )
        return _FakeQueryResult([])

    def createDataFrame(self, rows, schema=None):
        return _FakeQueryResult(list(rows))


# ---------------------------------------------------------------------------
# ops/backfill_replay.py
# ---------------------------------------------------------------------------

_PREVIEW = {
    "would_change": [
        {
            "symbol": "^AXJO",
            "bar_ts": START.isoformat(),
            "resolution": "update",
            "before": {"close": 9101.0, "offset": 41, "topic": "asx_index_5m"},
            "after": {"close": 9110.0, "offset": -1, "topic": "yahoo"},
        }
    ],
    "would_change_count": 1,
    "insert_count": 1,
    "noop_count": 0,
    "stale_count": 0,
    "conflict_count": 0,
    "conflicts": [],
}


def _patch_backfill(monkeypatch, spark=None):
    """Wire fake collaborators into backfill_replay.main."""
    spark = spark or _FakeSpark()
    merged: list = []
    gold_calls: list = []
    writes: list = []
    monkeypatch.setattr(backfill_replay, "_get_spark", lambda: spark)
    monkeypatch.setattr(
        backfill_replay,
        "_read_source_fn",
        lambda s, c, a: lambda plan: SourceRead(
            batch="fake-batch",
            present_bar_ts=[START, START + timedelta(minutes=5)],
            available_min=START - timedelta(days=1),
            available_max=END + timedelta(days=1),
        ),
    )
    monkeypatch.setattr(
        backfill_replay,
        "merge_silver",
        lambda batch, catalog, **kw: merged.append(
            (batch, catalog, kw)
        )
        or {"inserts": 1, "updates": 1, "quarantine": 0},
    )
    monkeypatch.setattr(
        backfill_replay,
        "_apply_gold_fn",
        lambda s, c: lambda consumer: gold_calls.append(consumer)
        or {"gate_status": "PASS"},
    )
    monkeypatch.setattr(
        backfill_replay, "_write_run_fn", lambda s, c: writes.append
    )
    monkeypatch.setattr(
        backfill_replay, "_existing_runs", lambda s, c, r: []
    )
    monkeypatch.setattr(
        backfill_replay, "_preview_fn", lambda s, c, r: lambda read: _PREVIEW
    )
    return spark, merged, gold_calls, writes


def _backfill_args(*extra: str) -> list[str]:
    return [
        "--source",
        "yahoo",
        "--start",
        "2026-12-10T00:00:00Z",
        "--end",
        "2026-12-10T06:00:00Z",
        *extra,
    ]


def test_backfill_dry_run_prints_plan_and_writes_nothing(
    monkeypatch, capsys
) -> None:
    _spark, merged, gold_calls, writes = _patch_backfill(monkeypatch)
    assert backfill_replay.main(_backfill_args("--dry-run")) == 0
    out = capsys.readouterr().out
    assert "dry-run plan for" in out
    assert "coverage: present=2 expected=60" in out
    assert "conflict preview: 1 accepted row(s) would change" in out
    assert "close 9101.0->9110.0" in out
    assert "writes: none (dry-run)" in out
    assert merged == []
    assert gold_calls == []
    assert writes == []


def test_backfill_execute_without_incident_id_exits_2(monkeypatch) -> None:
    _patch_backfill(monkeypatch)
    with pytest.raises(SystemExit) as exc:
        backfill_replay.main(_backfill_args("--execute"))
    assert exc.value.code == 2


def test_backfill_dry_run_and_execute_together_exits_2(monkeypatch) -> None:
    _patch_backfill(monkeypatch)
    with pytest.raises(SystemExit) as exc:
        backfill_replay.main(
            _backfill_args("--dry-run", "--execute", "--incident-id", "INC-1")
        )
    assert exc.value.code == 2


def test_backfill_execute_calls_fake_source_merge_gold(
    monkeypatch, capsys
) -> None:
    _spark, merged, gold_calls, writes = _patch_backfill(monkeypatch)
    assert (
        backfill_replay.main(
            _backfill_args("--execute", "--incident-id", "INC-1")
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "backfill succeeded" in out
    assert "accepted rows changed: 1" in out
    # The real execute_backfill ran with the fake collaborators.
    assert len(merged) == 1
    batch, catalog, kwargs = merged[0]
    assert batch == "fake-batch"
    assert catalog == "asx_dev"
    assert kwargs["approved_override"] is True
    assert kwargs["run_id"].startswith("replay:yahoo:")
    assert gold_calls == ["gold_fact", "gold_daily", "gold_ma"]
    # STARTED then SUCCEEDED run rows, with the before/after summary.
    assert [w["status"] for w in writes] == ["STARTED", "SUCCEEDED"]
    assert writes[-1]["rows_in"] == 2
    assert "close 9101.0->9110.0" in writes[-1]["details"]


def test_backfill_bad_interval_returns_2(monkeypatch) -> None:
    _patch_backfill(monkeypatch)
    assert (
        backfill_replay.main(
            [
                "--source",
                "yahoo",
                "--start",
                "2026-12-10T06:00:00Z",
                "--end",
                "2026-12-10T00:00:00Z",
                "--dry-run",
            ]
        )
        == 2
    )


# ---------------------------------------------------------------------------
# ops/checkpoint_recovery.py
# ---------------------------------------------------------------------------


def _patch_checkpoint(monkeypatch, *, new_path_exists=False, present=2):
    spark = _FakeSpark()
    log_calls: list = []
    monkeypatch.setattr(checkpoint_recovery, "_get_spark", lambda: spark)
    monkeypatch.setattr(
        checkpoint_recovery,
        "read_bronze_source",
        lambda s, c, start, end: SourceRead(
            batch="fake-batch",
            present_bar_ts=[START] * present,
            available_min=START - timedelta(days=1),
            available_max=END + timedelta(days=1),
        ),
    )
    monkeypatch.setattr(
        checkpoint_recovery, "_path_exists", lambda p: new_path_exists
    )
    monkeypatch.setattr(checkpoint_recovery, "log_run", lambda *a, **kw: log_calls.append((a, kw)))
    return spark, log_calls


def _checkpoint_args(*extra: str) -> list[str]:
    return [
        "--stream",
        "silver",
        "--old-checkpoint",
        "/Volumes/asx_dev/ops/checkpoints/silver_events",
        "--new-checkpoint",
        "/Volumes/asx_dev/ops/checkpoints/silver_events_rec1",
        "--start",
        "2026-12-10T00:00:00Z",
        "--end",
        "2026-12-10T06:00:00Z",
        "--boundary-value",
        "42",
        *extra,
    ]


def test_checkpoint_dry_run_prints_plan_and_writes_nothing(
    monkeypatch, capsys
) -> None:
    _spark, log_calls = _patch_checkpoint(monkeypatch)
    assert checkpoint_recovery.main(_checkpoint_args()) == 0
    out = capsys.readouterr().out
    assert "checkpoint recovery plan (dry-run)" in out
    assert "old checkpoint (preserved)" in out
    assert "new checkpoint (isolated)" in out
    assert "Bronze bars: 2" in out
    assert "writes: none (inspect/dry-run)" in out
    assert log_calls == []


def test_checkpoint_dry_run_rejects_existing_new_path(monkeypatch) -> None:
    _patch_checkpoint(monkeypatch, new_path_exists=True)
    assert checkpoint_recovery.main(_checkpoint_args()) == 1


def test_checkpoint_execute_without_approval_is_rejected(monkeypatch) -> None:
    _patch_checkpoint(monkeypatch)
    assert (
        checkpoint_recovery.main(
            _checkpoint_args("--execute", "--incident-id", "INC-1")
        )
        == 1
    )


def test_checkpoint_execute_records_approved_plan(monkeypatch, capsys) -> None:
    _spark, log_calls = _patch_checkpoint(monkeypatch)
    assert (
        checkpoint_recovery.main(
            _checkpoint_args(
                "--execute", "--approve", "--incident-id", "INC-1"
            )
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "checkpoint recovery plan (EXECUTE)" in out
    assert "recorded in ops.pipeline_runs as" in out
    assert len(log_calls) == 1
    _args, kwargs = log_calls[0]
    assert kwargs["run_id"] == "checkpoint-recovery:silver:INC-1"
    assert "silver_events_rec1" in kwargs["details"]


def test_checkpoint_no_coverage_is_rejected(monkeypatch) -> None:
    _patch_checkpoint(monkeypatch, present=0)
    assert checkpoint_recovery.main(_checkpoint_args()) == 1


# ---------------------------------------------------------------------------
# ops/rollback_restore.py
# ---------------------------------------------------------------------------


def _patch_restore(monkeypatch, *, cursors=None):
    spark = _FakeSpark()
    log_calls: list = []
    monkeypatch.setattr(rollback_restore, "_get_spark", lambda: spark)
    monkeypatch.setattr(
        rollback_restore,
        "get_cdf_cursor",
        lambda s, consumer, catalog: (cursors or {}).get(consumer),
    )
    monkeypatch.setattr(rollback_restore, "log_run", lambda *a, **kw: log_calls.append((a, kw)))
    return spark, log_calls


def _restore_args(*extra: str) -> list[str]:
    return [
        "--table",
        "silver.asx_index_5m",
        "--version",
        "6",
        "--incident-id",
        "INC-3",
        *extra,
    ]


def test_restore_analysis_only_writes_nothing(monkeypatch, capsys) -> None:
    spark, log_calls = _patch_restore(
        monkeypatch, cursors={"gold_fact": 8, "gold_daily": 6, "gold_ma": 4}
    )
    assert rollback_restore.main(_restore_args()) == 0
    out = capsys.readouterr().out
    assert "restore impact analysis for asx_dev.silver.asx_index_5m" in out
    assert "target version: 6 (current: 8)" in out
    assert "commits undone: 2" in out
    assert "writes: none (analysis only)" in out
    assert not any("RESTORE TABLE" in q for q in spark.sql_calls)
    assert log_calls == []


def test_restore_unknown_version_is_rejected(monkeypatch) -> None:
    _patch_restore(monkeypatch)
    assert rollback_restore.main(_restore_args("--version", "99")) == 1


def test_restore_execute_without_approval_is_rejected(monkeypatch) -> None:
    spark, log_calls = _patch_restore(monkeypatch)
    assert (
        rollback_restore.main(_restore_args("--execute", "--writers-paused"))
        == 1
    )
    assert not any("RESTORE TABLE" in q for q in spark.sql_calls)
    assert log_calls == []


def test_restore_execute_without_writers_paused_is_rejected(
    monkeypatch,
) -> None:
    spark, log_calls = _patch_restore(monkeypatch)
    assert rollback_restore.main(_restore_args("--execute", "--approve")) == 1
    assert not any("RESTORE TABLE" in q for q in spark.sql_calls)
    assert log_calls == []


def test_restore_approved_execute_restores_and_records(
    monkeypatch, capsys
) -> None:
    spark, log_calls = _patch_restore(
        monkeypatch, cursors={"gold_fact": 8, "gold_daily": 6, "gold_ma": 4}
    )
    assert (
        rollback_restore.main(
            _restore_args("--execute", "--approve", "--writers-paused")
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "restore executed: asx_dev.silver.asx_index_5m -> version 6" in out
    restore_sql = [q for q in spark.sql_calls if "RESTORE TABLE" in q]
    assert len(restore_sql) == 1
    assert "TO VERSION AS OF 6" in restore_sql[0]
    assert len(log_calls) == 1
    _args, kwargs = log_calls[0]
    assert kwargs["run_id"] == "restore:silver.asx_index_5m:6:INC-3"
    assert "restored_to=6" in kwargs["details"]
