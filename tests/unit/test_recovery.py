"""Backfill / checkpoint / restore / CDF recovery (Phase 5, EH4–EH7).

Pure-Python tests over the fake Spark session below. The fake
records every SQL statement, answers CDF-cursor, DESCRIBE HISTORY
and work-item queries from stored state, and can be told to fail a
matching statement exactly once — the partial-write simulation.
Real Delta/CDF behaviour is covered by the opt-in Databricks
integration test, not here.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from asx_index.dq import DataQualityError
from asx_index.errors import (
    CDF_GAP,
    CheckpointError,
    PipelineError,
    RestoreError,
    RunLockError,
    SourceCoverageError,
)
from asx_index.recovery import (
    SourceRead,
    build_backfill_plan,
    check_run_lock,
    check_source_coverage,
    execute_backfill,
    expected_session_slots,
    plan_restore,
    preview_backfill_conflicts,
    recover_gold_consumer,
    validate_cdf_range,
    validate_checkpoint_recovery,
    validate_restore_execution,
)
from asx_index.tables import (
    RESOLUTION_STALE,
    RESOLUTION_UPDATE,
    SilverCandidate,
    apply_silver_batch,
    build_silver_batch,
    dedup_candidates,
    merge_silver,
    resolve_against_accepted,
)


# ---------------------------------------------------------------------------
# Fake Spark
# ---------------------------------------------------------------------------
#
class _FakeRow(dict):
    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)

    def asDict(self):
        return dict(self)


class _FakeQueryResult:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class _FakeDF:
    def __init__(self, spark, rows):
        self._spark = spark
        self._rows = rows

    def createOrReplaceTempView(self, name):
        self._spark.views[name] = self._rows

    def count(self):
        return len(self._rows)


class _FakeCDF:
    """Fake Delta change-feed DataFrame: filter is a no-op."""

    def __init__(self, spark):
        self._spark = spark

    def filter(self, _expr):
        return self

    def collect(self):
        return [_FakeRow(r) for r in self._spark.silver_rows]


class _FakeReader:
    def __init__(self, spark):
        self._spark = spark

    def format(self, _fmt):
        return self

    def option(self, _key, _value):
        return self

    def table(self, _name):
        return _FakeCDF(self._spark)


class _FakeBatchDF:
    """Fake Bronze streaming batch: Kafka-shaped rows."""

    def __init__(self, spark, rows):
        self.sql_ctx = SimpleNamespace(sparkSession=spark)
        self._rows = rows

    def collect(self):
        return self._rows


class FakeSpark:
    """Records SQL; stateful cursor/version/work-item answers."""

    def __init__(self):
        self.statements: list[str] = []
        self.views: dict[str, list] = {}
        self.cursors: dict[str, int | None] = {}
        self.silver_versions: list[int] = [0]
        self.silver_rows: list[dict] = []
        self.work_item_status: dict[str, str] = {}
        self.fail_once: list[tuple[str, Exception]] = []
        self.merges: list[str] = []
        self.runs: list[dict] = []

    @property
    def read(self):
        return _FakeReader(self)

    def createDataFrame(self, rows, schema=None):
        return _FakeDF(self, list(rows))

    def sql(self, query):
        self.statements.append(query)
        for fragment, exc in list(self.fail_once):
            if fragment in query:
                self.fail_once.remove((fragment, exc))
                raise exc
        if "MERGE INTO" in query:
            self.merges.append(query)
            if "pipeline_runs" in query:
                for row in self.views.get("pipeline_run_batch", []):
                    existing = next(
                        (
                            r
                            for r in self.runs
                            if r["run_id"] == row["run_id"]
                            and r["attempt_id"] == row["attempt_id"]
                        ),
                        None,
                    )
                    if existing is not None:
                        existing.update(row)
                    else:
                        self.runs.append(dict(row))
                return _FakeQueryResult([])
            if "historical_work_items" in query:
                m = re.search(r"work_item_id = '([^']+)'", query)
                if m and "WHEN MATCHED" in query:
                    self.work_item_status[m.group(1)] = "APPROVED"
                return _FakeQueryResult([])
            if "ops.watermarks" in query:
                m = re.search(r"(\d+) AS last_committed_version", query)
                consumer = re.search(r"'([^']+)' AS consumer_name", query)
                if m and consumer:
                    self.cursors[consumer.group(1)] = int(m.group(1))
                return _FakeQueryResult([])
            return _FakeQueryResult([])
        if "UPDATE" in query and "pipeline_runs" in query:
            return _FakeQueryResult([])
        if "last_committed_version" in query:
            consumer = re.search(r"consumer_name = '([^']+)'", query)
            name = consumer.group(1) if consumer else None
            # A stored cursor of 0 is a real cursor, not "no cursor".
            rows = (
                [_FakeRow({"last_committed_version": self.cursors[name]})]
                if name is not None and name in self.cursors
                else []
            )
            return _FakeQueryResult(rows)
        if "DESCRIBE HISTORY" in query:
            return _FakeQueryResult(
                [_FakeRow({"version": v}) for v in self.silver_versions]
            )
        if "SELECT status FROM" in query and "historical_work_items" in query:
            m = re.search(r"work_item_id = '([^']+)'", query)
            status = (
                self.work_item_status.get(m.group(1), "PENDING") if m else "PENDING"
            )
            return _FakeQueryResult([_FakeRow({"status": status})])
        if "SELECT * FROM" in query and "silver" in query:
            return _FakeQueryResult(self.silver_rows)
        return _FakeQueryResult([])

    def has(self, fragment: str) -> bool:
        return any(fragment in s for s in self.statements)


def _bar(bar_ts: datetime, *, close: float = 9100.0, offset: int = 0) -> dict:
    return {
        "symbol": "^AXJO",
        "bar_ts": bar_ts,
        "open": 9100.0,
        "high": 9110.0,
        "low": 9090.0,
        "close": close,
        "volume": None,
        "kafka_offset": offset,
        "kafka_partition": 0,
        "kafka_timestamp": bar_ts,
        "kafka_key": f"^AXJO|{bar_ts.strftime('%Y-%m-%dT%H:%M:%SZ')}",
    }


def _payload(bar_ts: datetime, *, close: float = 9100.0) -> bytes:
    return json.dumps(
        {
            "symbol": "^AXJO",
            "bar_ts": bar_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "open": 9100.0,
            "high": 9110.0,
            "low": 9090.0,
            "close": close,
            "volume": None,
        }
    ).encode()


def _candidate(
    bar_ts: datetime,
    *,
    close: float = 9100.0,
    offset: int = 0,
    topic: str = "asx_index_5m",
    **kw,
) -> SilverCandidate:
    return SilverCandidate(
        symbol="^AXJO",
        bar_ts=bar_ts,
        open=9100.0,
        high=9110.0,
        low=9090.0,
        close=close,
        volume=None,
        topic=topic,
        partition=0,
        offset=offset,
        kafka_timestamp=bar_ts,
        **kw,
    )


START = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)  # Thursday
END = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)


# --- EH4: backfill planning --------------------------------------------------
#
def test_build_backfill_plan_dry_run_by_default() -> None:
    plan = build_backfill_plan(
        source="yahoo", symbol="^AXJO", start=START, end=END, incident_id=None
    )
    assert plan.dry_run is True
    assert plan.execute is False
    assert plan.incident_id == ""
    assert plan.replay_id == (
        "replay:yahoo:^AXJO:2026-12-10T00:00:00Z:2026-12-10T06:00:00Z"
    )


def test_build_backfill_plan_execute_requires_incident() -> None:
    with pytest.raises(ValueError, match="requires --incident-id"):
        build_backfill_plan(
            source="yahoo",
            symbol="^AXJO",
            start=START,
            end=END,
            incident_id=None,
            execute=True,
        )
    plan = build_backfill_plan(
        source="yahoo",
        symbol="^AXJO",
        start=START,
        end=END,
        incident_id="INC-1",
        operator="angela",
        execute=True,
    )
    assert plan.execute is True
    assert plan.dry_run is False
    assert plan.operator == "angela"


def test_build_backfill_plan_rejects_bad_inputs() -> None:
    with pytest.raises(ValueError, match="unknown backfill source"):
        build_backfill_plan(
            source="s3", symbol="^AXJO", start=START, end=END, incident_id=None
        )
    with pytest.raises(ValueError, match="must be"):
        build_backfill_plan(
            source="yahoo", symbol="AAPL", start=START, end=END, incident_id=None
        )
    with pytest.raises(ValueError, match="earlier than backfill end"):
        build_backfill_plan(
            source="yahoo", symbol="^AXJO", start=END, end=START, incident_id=None
        )
    with pytest.raises(ValueError, match="exceeds 60 days"):
        build_backfill_plan(
            source="yahoo",
            symbol="^AXJO",
            start=START,
            end=START + timedelta(days=61),
            incident_id=None,
        )
    with pytest.raises(ValueError, match="timezone-aware"):
        build_backfill_plan(
            source="yahoo",
            symbol="^AXJO",
            start=START.replace(tzinfo=None),
            end=END,
            incident_id=None,
        )


def test_backfill_replay_id_is_deterministic() -> None:
    a = build_backfill_plan(
        source="kafka",
        symbol="^AXJO",
        start=START,
        end=END,
        incident_id=None,
        operator="op-a",
    )
    b = build_backfill_plan(
        source="kafka",
        symbol="^AXJO",
        start=START,
        end=END,
        incident_id=None,
        operator="op-b",
    )
    assert a.replay_id == b.replay_id


def test_expected_session_slots() -> None:
    # Thursday 2026-12-10, 00:00–06:00 UTC = 11:00–17:00 Sydney (AEDT):
    # session slots 10:00–15:55 Sydney fall at 00:00–04:55 UTC = 60 bars.
    slots = expected_session_slots(START, END)
    assert len(slots) == 60
    assert slots[0] == datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    assert slots[-1] == datetime(2026, 12, 10, 4, 55, tzinfo=UTC)
    # Saturday and Sunday have no session.
    saturday = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    assert expected_session_slots(saturday, saturday + timedelta(hours=6)) == []
    sunday = datetime(2026, 12, 13, 0, 0, tzinfo=UTC)
    assert expected_session_slots(sunday, sunday + timedelta(hours=6)) == []


def test_check_source_coverage() -> None:
    slots = expected_session_slots(START, END)
    full = check_source_coverage(
        start=START,
        end=END,
        present_bar_ts=slots,
        available_min=START - timedelta(days=1),
        available_max=END + timedelta(days=1),
    )
    assert full.ok is True
    assert full.present_count == 60
    assert full.missing_slots == ()
    # No source rows at all: not executable.
    empty = check_source_coverage(
        start=START,
        end=END,
        present_bar_ts=[],
        available_min=START - timedelta(days=1),
        available_max=END + timedelta(days=1),
    )
    assert empty.ok is False
    assert empty.present_count == 0
    # Interval outside the source's retained range.
    outside = check_source_coverage(
        start=START,
        end=END,
        present_bar_ts=slots,
        available_min=START - timedelta(days=1),
        available_max=END - timedelta(hours=1),
    )
    assert outside.out_of_range is True
    assert outside.ok is False
    # Interior gaps are recorded, not fabricated, and do not block.
    gapped = check_source_coverage(
        start=START,
        end=END,
        present_bar_ts=[START],
        available_min=START - timedelta(days=1),
        available_max=END + timedelta(days=1),
    )
    assert gapped.ok is True
    assert gapped.present_count == 1
    assert len(gapped.missing_slots) == 59


def test_check_run_lock() -> None:
    assert check_run_lock([], "replay-1") is None
    with pytest.raises(RunLockError, match="already held"):
        check_run_lock(
            [{"run_id": "replay-1", "status": "RUNNING"}], "replay-1"
        )
    with pytest.raises(RunLockError, match="already held"):
        check_run_lock(
            [{"run_id": "replay-1", "status": "STARTED"}], "replay-1"
        )
    # A completed run does not hold the lock; a different run id is free.
    assert (
        check_run_lock(
            [{"run_id": "replay-1", "status": "SUCCEEDED"}], "replay-1"
        )
        is None
    )
    assert (
        check_run_lock(
            [{"run_id": "replay-1", "status": "RUNNING"}], "replay-2"
        )
        is None
    )


def _approved_plan() -> object:
    return build_backfill_plan(
        source="yahoo",
        symbol="^AXJO",
        start=START,
        end=END,
        incident_id="INC-1",
        operator="angela",
        execute=True,
    )


def _source_read(bars: list[datetime]) -> SourceRead:
    return SourceRead(
        batch="fake-batch",
        present_bar_ts=bars,
        available_min=START - timedelta(days=1),
        available_max=END + timedelta(days=1),
    )


def test_execute_backfill_dry_run_writes_nothing() -> None:
    plan = build_backfill_plan(
        source="yahoo", symbol="^AXJO", start=START, end=END, incident_id=None
    )
    writes: list = []
    out = execute_backfill(
        plan,
        catalog="asx_dev",
        read_source=lambda p: _source_read([START]),
        merge_silver_fn=lambda *a, **kw: {"inserts": 1},
        apply_gold_fn=lambda c: {"gate_status": "PASS"},
        write_run_fn=writes.append,
        existing_runs=[],
    )
    assert out["mode"] == "dry_run"
    assert out["present_count"] == 1
    assert out["coverage_ok"] is True
    assert out["writes"] == []
    assert writes == []


def test_execute_backfill_execute_writes_and_recomputes_gold() -> None:
    plan = _approved_plan()
    writes: list = []
    gold_calls: list = []
    merged: list = []

    def merge_silver_fn(batch, catalog, *, run_id, approved_override):
        merged.append((batch, catalog, run_id, approved_override))
        return {"inserts": 2, "updates": 0, "quarantine": 0}

    out = execute_backfill(
        plan,
        catalog="asx_dev",
        read_source=lambda p: _source_read(
            [START, START + timedelta(minutes=5)]
        ),
        merge_silver_fn=merge_silver_fn,
        apply_gold_fn=lambda c: gold_calls.append(c) or {
            "gate_status": "PASS"
        },
        write_run_fn=writes.append,
        existing_runs=[],
    )
    assert out["mode"] == "execute"
    assert out["present_count"] == 2
    assert gold_calls == ["gold_fact", "gold_daily", "gold_ma"]
    assert out["writes"] == ["silver", "gold_fact", "gold_daily", "gold_ma"]
    assert merged == [("fake-batch", "asx_dev", plan.replay_id, True)]
    assert writes[0]["status"] == "STARTED"
    assert writes[-1]["status"] == "SUCCEEDED"
    assert writes[-1]["rows_in"] == 2
    assert writes[-1]["rows_out"] == 2


def test_execute_backfill_idempotent_second_run() -> None:
    plan = _approved_plan()
    calls = {"silver": 0}
    writes: list = []

    kwargs = {
        "catalog": "asx_dev",
        "read_source": lambda p: _source_read([START]),
        "merge_silver_fn": lambda batch, catalog, **kw: calls.__setitem__(
            "silver", calls["silver"] + 1
        )
        or {"inserts": 1, "updates": 0, "quarantine": 0},
        "apply_gold_fn": lambda c: {"gate_status": "PASS"},
        "write_run_fn": writes.append,
        "existing_runs": [],
    }
    first = execute_backfill(plan, **kwargs)
    # The SUCCEEDED rows do not hold the lock, so a second run of the
    # same interval is allowed — and, because the MERGE is idempotent,
    # it lands in the same state. (Only the latest row per attempt
    # survives in pipeline_runs: the STARTED row is MERGE-upserted to
    # SUCCEEDED, so the lock check sees no active run.)
    kwargs["existing_runs"] = [writes[-1]]
    second = execute_backfill(plan, **kwargs)
    assert first["mode"] == second["mode"] == "execute"
    assert calls["silver"] == 2
    assert first["present_count"] == second["present_count"] == 1
    assert all(w["status"] in ("STARTED", "SUCCEEDED") for w in writes)


def test_execute_backfill_gate_failure_blocks_and_marks_failed() -> None:
    plan = _approved_plan()
    writes: list = []
    with pytest.raises(DataQualityError, match="gold_daily"):
        execute_backfill(
            plan,
            catalog="asx_dev",
            read_source=lambda p: _source_read([START]),
            merge_silver_fn=lambda batch, catalog, **kw: {
                "inserts": 1,
                "updates": 0,
                "quarantine": 0,
            },
            apply_gold_fn=lambda c: (
                {"gate_status": "PASS"}
                if c != "gold_daily"
                else {"gate_status": "FAIL"}
            ),
            write_run_fn=writes.append,
            existing_runs=[],
        )
    assert writes[-1]["status"] == "FAILED"
    assert writes[-1]["error_code"] == "DQ_GATE_FAILURE"


def test_execute_backfill_missing_coverage_fails_without_silver_write() -> None:
    plan = _approved_plan()
    writes: list = []
    merged: list = []
    with pytest.raises(SourceCoverageError, match="does not cover"):
        execute_backfill(
            plan,
            catalog="asx_dev",
            read_source=lambda p: _source_read([]),
            merge_silver_fn=lambda batch, catalog, **kw: merged.append(1),
            apply_gold_fn=lambda c: {"gate_status": "PASS"},
            write_run_fn=writes.append,
            existing_runs=[],
        )
    assert merged == []
    assert writes[-1]["status"] == "FAILED"
    assert writes[-1]["error_code"] == "SOURCE_UNAVAILABLE"


# --- EH4/M3: replay-mode records ---------------------------------------------
#
def test_replay_candidate_requires_approved_override() -> None:
    accepted = _candidate(START, offset=41)
    replay = _candidate(START, close=9101.0, offset=100, ingestion_mode="replay")
    # Larger offset, but a replay without approval is STALE.
    assert resolve_against_accepted(replay, accepted) == RESOLUTION_STALE
    # An approved Kafka/Bronze replay still needs a newer offset —
    # the approval bypasses AGE ROUTING only, not the offset guard
    # (audit H1). Only an approved Yahoo override row may supersede
    # Kafka-offset precedence.
    approved = _candidate(
        START,
        close=9101.0,
        offset=100,
        ingestion_mode="replay",
        approved_override=True,
    )
    assert resolve_against_accepted(approved, accepted) == RESOLUTION_UPDATE
    yahoo = _candidate(
        START,
        close=9101.0,
        topic="yahoo",
        offset=-1,
        ingestion_mode="replay",
        approved_override=True,
        replay_run_id="INC-1",
        override_replay_id="INC-1",
    )
    assert resolve_against_accepted(yahoo, accepted) == RESOLUTION_UPDATE
    # Control: a normal candidate with a larger offset wins.
    normal = _candidate(START, close=9101.0, offset=100)
    assert resolve_against_accepted(normal, accepted) == RESOLUTION_UPDATE


def test_dedup_drops_unapproved_replay_when_normal_exists() -> None:
    normal = _candidate(START, offset=41)
    replay = _candidate(START, close=9101.0, offset=100, ingestion_mode="replay")
    result = dedup_candidates([normal, replay])
    assert result.winners == [normal]
    # A batch of only replay records still picks its max offset — the
    # resolution against Silver then marks it stale unless approved.
    only_replay = dedup_candidates([replay])
    assert only_replay.winners == [replay]
    assert (
        resolve_against_accepted(replay, normal) == RESOLUTION_STALE
    )


def test_restart_idempotency_apply_silver_batch_twice() -> None:
    candidate = _candidate(START, offset=41)
    first = apply_silver_batch([candidate], {})
    second = apply_silver_batch([candidate], {})
    assert first.inserts == second.inserts == [candidate]
    assert first.updates == second.updates == []
    # After the first application, the same batch is a no-op.
    applied = apply_silver_batch([candidate], {candidate.key: candidate})
    assert applied.inserts == []
    assert applied.noops == [candidate]


def test_no_withwatermark_in_notebooks() -> None:
    # Phase 7 (DEP5): the original test used parents[1] (tests/) so
    # it globbed a non-existent directory and always passed without
    # scanning anything. Fixed to scan the real notebooks/ tree, and
    # AST-based so the legitimate docstring mentions ("do NOT use a
    # watermark") do not count as calls.
    import ast
    import pathlib

    repo = pathlib.Path(__file__).resolve().parents[2]
    notebooks = list((repo / "notebooks").glob("*.py"))
    assert notebooks, "expected notebook files to scan"
    for notebook in notebooks:
        tree = ast.parse(notebook.read_text(encoding="utf-8"))
        calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Attribute)
            and node.attr == "withWatermark"
        ]
        assert calls == [], notebook.name


def test_valid_old_bar_becomes_work_item_not_quarantine() -> None:
    spark = FakeSpark()
    old_ts = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)  # >24h before arrival
    arrival = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)
    batch = _FakeBatchDF(
        spark,
        [
            {
                "value": _payload(old_ts),
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 5,
                "timestamp": arrival,
            }
        ],
    )
    counts = merge_silver(batch, "asx_dev", batch_id=1)
    assert counts["historical_pending"] == 1
    assert counts["work_items"] == 1
    assert counts["quarantine"] == 0
    assert counts["invalid"] == 0
    work_item_merges = [
        s for s in spark.merges if "historical_work_items" in s
    ]
    assert len(work_item_merges) == 1
    # Insert-only: no WHEN MATCHED clause, so a re-run cannot duplicate.
    assert "WHEN NOT MATCHED THEN INSERT" in work_item_merges[0]
    assert "WHEN MATCHED" not in work_item_merges[0]
    # The bar was never quarantined merely for age (the CREATE TABLE
    # for ops.quarantine in ensure_ops_tables is DDL, not a write).
    assert not any(
        "MERGE INTO asx_dev.ops.quarantine" in s for s in spark.statements
    )


def test_merge_silver_approved_override_lands_old_bar_in_silver() -> None:
    spark = FakeSpark()
    old_ts = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
    arrival = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)
    batch = _FakeBatchDF(
        spark,
        [
            {
                "value": _payload(old_ts),
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 5,
                "timestamp": arrival,
            }
        ],
    )
    counts = merge_silver(
        batch, "asx_dev", batch_id=1, approved_override=True
    )
    assert counts["approved_backfill"] == 1
    assert counts["work_items"] == 0
    assert counts["inserts"] == 1
    # No work-item write at all (the CREATE TABLE in ensure_ops_tables
    # is DDL, not a write).
    assert not any(
        "MERGE INTO" in s and "historical_work_items" in s
        for s in spark.statements
    )


# --- EH5: checkpoint recovery -------------------------------------------------
#
def test_validate_checkpoint_recovery_requires_new_path() -> None:
    plan = validate_checkpoint_recovery(
        stream="bronze",
        old_path="/Volumes/asx_dev/ops/checkpoints/bronze_kafka",
        new_path="/Volumes/asx_dev/ops/checkpoints/bronze_kafka_v2",
        start=START,
        end=END,
        incident_id="INC-2",
        boundary_value="0",
        new_path_exists=False,
        coverage_ok=True,
        approved=False,
        execute=False,
    )
    assert plan.boundary == "kafka_offsets"
    assert plan.new_path != plan.old_path
    assert "stop affected jobs" in plan.steps[0]

    base = {
        "stream": "bronze",
        "old_path": "/a",
        "new_path": "/b",
        "start": START,
        "end": END,
        "incident_id": "INC-2",
        "boundary_value": "0",
        "new_path_exists": False,
        "coverage_ok": True,
        "approved": False,
        "execute": False,
    }
    with pytest.raises(CheckpointError, match="must differ"):
        validate_checkpoint_recovery(**{**base, "new_path": "/a"})
    with pytest.raises(CheckpointError, match="already exists"):
        validate_checkpoint_recovery(**{**base, "new_path_exists": True})
    with pytest.raises(CheckpointError, match="does not cover"):
        validate_checkpoint_recovery(**{**base, "coverage_ok": False})
    with pytest.raises(CheckpointError, match="unknown checkpoint stream"):
        validate_checkpoint_recovery(**{**base, "stream": "gold"})
    with pytest.raises(CheckpointError, match="starting boundary"):
        validate_checkpoint_recovery(**{**base, "boundary_value": ""})
    with pytest.raises(CheckpointError, match="requires explicit approval"):
        validate_checkpoint_recovery(
            **{**base, "execute": True, "approved": False}
        )


def test_validate_checkpoint_recovery_silver_boundary() -> None:
    plan = validate_checkpoint_recovery(
        stream="silver",
        old_path="/a",
        new_path="/b",
        start=START,
        end=END,
        incident_id="INC-2",
        boundary_value="11",
        new_path_exists=False,
        coverage_ok=True,
        approved=True,
        execute=True,
    )
    assert plan.boundary == "delta_version"
    assert plan.boundary_value == "11"


# --- EH6: CDF / partial Gold-write recovery ------------------------------------
#
def test_validate_cdf_range() -> None:
    assert validate_cdf_range(5, 10, 1).start == 6
    assert validate_cdf_range(5, 10, 1).end == 10
    # Nothing new: empty range.
    assert validate_cdf_range(10, 10, 1).empty is True
    # Gap: the cursor points before the earliest retained version.
    with pytest.raises(PipelineError) as excinfo:
        validate_cdf_range(0, 10, 5)
    assert excinfo.value.error_code == CDF_GAP
    # Bootstrap (no cursor) starts at the earliest retained version.
    assert validate_cdf_range(None, 10, 5).start == 0
    # A cursor ahead of current is an empty range, not an error.
    assert validate_cdf_range(11, 10, 1).empty is True


def test_recover_gold_consumer_partial_write_then_recovery() -> None:
    spark = FakeSpark()
    spark.cursors["gold_fact"] = 5
    spark.silver_versions = list(range(1, 11))
    # First attempt: the cursor MERGE fails with a permanent error
    # AFTER the fact write ran — the classic crash between write and
    # cursor update. The consumer must stay at 5.
    spark.fail_once.append(
        ("MERGE INTO asx_dev.ops.watermarks", ValueError("watermarks down"))
    )
    with pytest.raises(ValueError, match="watermarks down"):
        recover_gold_consumer(spark, "asx_dev", "gold_fact")
    assert spark.cursors["gold_fact"] == 5
    # Retry: re-reads the uncommitted range (6..10) and advances.
    result = recover_gold_consumer(spark, "asx_dev", "gold_fact")
    assert result["cursor_after"] == 10
    assert result["rows"] == 0  # fake has no silver rows; semantics hold
    assert result["recovered"] is True
    assert result["range"] == [6, 10]
    assert spark.cursors["gold_fact"] == 10


def test_recover_gold_consumer_cdf_gap_does_not_advance() -> None:
    spark = FakeSpark()
    spark.cursors["gold_daily"] = 0
    spark.silver_versions = [5, 6, 7]  # versions 1..4 expired
    with pytest.raises(PipelineError) as excinfo:
        recover_gold_consumer(spark, "asx_dev", "gold_daily")
    assert excinfo.value.error_code == CDF_GAP
    assert spark.cursors["gold_daily"] == 0


def test_recover_gold_consumer_up_to_date_is_noop() -> None:
    spark = FakeSpark()
    spark.cursors["gold_ma"] = 10
    spark.silver_versions = list(range(1, 11))
    result = recover_gold_consumer(spark, "asx_dev", "gold_ma")
    assert result["mode"] == "up_to_date"
    assert result["cursor_after"] == 10
    assert result["recovered"] is False


def test_recover_gold_consumer_gate_failure_does_not_advance() -> None:
    spark = FakeSpark()
    spark.cursors["gold_fact"] = 5
    spark.silver_versions = list(range(1, 11))
    spark.silver_rows = [_bar(START, close=0.0)]  # invalid bar in range
    with pytest.raises(DataQualityError):
        recover_gold_consumer(spark, "asx_dev", "gold_fact")
    assert spark.cursors["gold_fact"] == 5


# --- EH7: restore ---------------------------------------------------------------
#
def test_plan_restore_requires_writer_pause_and_approval() -> None:
    plan = plan_restore(
        table="silver.asx_index_5m",
        target_version=6,
        history_versions=[5, 6, 7, 8],
        consumer_cursors={"gold_fact": 7},
        incident_id="INC-3",
    )
    assert plan.target_version == 6
    assert plan.current_version == 8
    assert plan.commits_undone == 2
    assert plan.rollback_version == 8
    assert plan.affected_consumers == ("gold_fact",)
    with pytest.raises(RestoreError, match="explicit approval"):
        validate_restore_execution(plan, approved=False, writers_paused=True)
    with pytest.raises(RestoreError, match="paused"):
        validate_restore_execution(plan, approved=True, writers_paused=False)
    assert (
        validate_restore_execution(plan, approved=True, writers_paused=True)
        is None
    )


def test_plan_restore_rejects_unknown_table_and_version() -> None:
    with pytest.raises(RestoreError, match="only medallion"):
        plan_restore(
            table="ops.pipeline_runs",
            target_version=1,
            history_versions=[1, 2, 3],
            consumer_cursors={},
            incident_id="INC-3",
        )
    with pytest.raises(RestoreError, match="not in the retained history"):
        plan_restore(
            table="silver.asx_index_5m",
            target_version=9,
            history_versions=[5, 6, 7],
            consumer_cursors={},
            incident_id="INC-3",
        )
    with pytest.raises(RestoreError, match="not older than the current"):
        plan_restore(
            table="silver.asx_index_5m",
            target_version=7,
            history_versions=[5, 6, 7],
            consumer_cursors={},
            incident_id="INC-3",
        )


def test_plan_restore_affected_consumers_and_rollback() -> None:
    plan = plan_restore(
        table="silver.asx_index_5m",
        target_version=6,
        history_versions=[5, 6, 7, 8],
        consumer_cursors={"gold_fact": 8, "gold_daily": 6, "gold_ma": 4},
        incident_id="INC-3",
    )
    assert set(plan.affected_consumers) == {"gold_fact", "gold_daily"}
    assert "gold_ma" not in plan.affected_consumers
    # Rollback-of-rollback: restore to the pre-restore current version.
    assert plan.rollback_version == 8
    gold_plan = plan_restore(
        table="gold.fact_asx_index_5m",
        target_version=6,
        history_versions=[5, 6, 7],
        consumer_cursors={},
        incident_id="INC-3",
    )
    assert gold_plan.affected_consumers == ("gold_fact",)
    assert "backfill" in " ".join(gold_plan.reconciliation)
    bronze_plan = plan_restore(
        table="bronze.kafka_asx_index",
        target_version=6,
        history_versions=[5, 6, 7],
        consumer_cursors={},
        incident_id="INC-3",
    )
    assert bronze_plan.affected_consumers == ("silver_events",)


# ---------------------------------------------------------------------------
# Phase 5 audit H1: approved_override bypasses AGE ROUTING only; only a
# Yahoo-override row may supersede Kafka-offset precedence, and its
# durable marker (override_replay_id) protects the correction from a
# later Kafka/Bronze replay.
# ---------------------------------------------------------------------------


def _corrected_accepted() -> SilverCandidate:
    """The Silver row after an approved Yahoo correction landed."""
    return _candidate(
        START,
        close=9110.0,
        topic="yahoo",
        offset=-1,
        approved_override=True,
        replay_run_id="INC-1",
        override_replay_id="INC-1",
    )


def test_bronze_backfill_over_corrected_key_does_not_regress() -> None:
    """An approved Bronze backfill over a Yahoo-corrected key is STALE.

    The accepted row carries the durable override marker, so neither
    an approved Bronze replay (any offset) nor an unapproved newer
    Kafka record can silently overwrite the correction.
    """
    accepted = _corrected_accepted()
    accepted_by_key = {("^AXJO", START): accepted}
    bronze_backfill = _candidate(
        START,
        close=9101.0,
        offset=200,
        approved_override=True,
        replay_run_id="INC-2",
    )
    assert resolve_against_accepted(bronze_backfill, accepted) == RESOLUTION_STALE
    assert apply_silver_batch([bronze_backfill], accepted_by_key).stale == [
        bronze_backfill
    ]
    # Plain offset ordering cannot beat the marker either.
    newer_kafka = _candidate(START, close=9101.0, offset=999)
    assert resolve_against_accepted(newer_kafka, accepted) == RESOLUTION_STALE


def test_yahoo_then_bronze_sequence_keeps_yahoo_correction() -> None:
    """Yahoo correction lands, then a Bronze replay cannot undo it."""
    yahoo = _candidate(
        START,
        close=9110.0,
        topic="yahoo",
        offset=-1,
        approved_override=True,
        replay_run_id="INC-1",
        override_replay_id="INC-1",
    )
    # Step 1: no accepted row — the Yahoo override inserts.
    first = apply_silver_batch([yahoo], {})
    assert first.inserts == [yahoo]
    assert first.updates == [] and first.stale == []
    # Step 2: the persisted row now carries the marker; a later
    # Bronze replay of the same key (stale values, newer offset)
    # must not regress it — even when approved.
    accepted = _corrected_accepted()
    bronze_replay = _candidate(
        START,
        close=9101.0,
        offset=200,
        ingestion_mode="replay",
        approved_override=True,
        replay_run_id="INC-2",
    )
    second = apply_silver_batch([bronze_replay], {("^AXJO", START): accepted})
    assert second.stale == [bronze_replay]
    assert not second.updates and not second.inserts
    # Step 3: only a NEWER approved Yahoo override may supersede it.
    yahoo2 = _candidate(
        START,
        close=9111.0,
        topic="yahoo",
        offset=-1,
        approved_override=True,
        replay_run_id="INC-3",
        override_replay_id="INC-3",
    )
    assert resolve_against_accepted(yahoo2, accepted) == RESOLUTION_UPDATE


def test_build_silver_batch_marks_yahoo_override_only() -> None:
    """The durable marker is set on Yahoo-override rows only."""
    yahoo_row = {
        "value": _payload(START, close=9110.0),
        "topic": "yahoo",
        "partition": 0,
        "offset": -1,
        "timestamp": START + timedelta(minutes=5),
    }
    kafka_row = {
        "value": _payload(START, close=9101.0),
        "topic": "asx_index_5m",
        "partition": 0,
        "offset": 200,
        "timestamp": START + timedelta(minutes=5),
    }
    built = build_silver_batch(
        [yahoo_row, kafka_row], approved_override=True, run_id="INC-1"
    )
    assert len(built.candidates) == 2
    yahoo_candidate = next(
        c for c in built.candidates if c.topic == "yahoo"
    )
    kafka_candidate = next(
        c for c in built.candidates if c.topic == "asx_index_5m"
    )
    assert yahoo_candidate.override_replay_id == "INC-1"
    assert yahoo_candidate.is_yahoo_override is True
    assert kafka_candidate.override_replay_id is None
    assert kafka_candidate.is_yahoo_override is False
    # The audit marker is independent of the in-memory audit id.
    assert kafka_candidate.replay_run_id == "INC-1"


def test_preview_backfill_conflicts_lists_would_change_keys() -> None:
    """The dry-run preview lists would-change keys with before/after.

    One distinct key per outcome — same-key candidates are deduped
    first, so a shared key cannot exercise all four outcomes.
    """
    t5 = START + timedelta(minutes=5)
    t10 = START + timedelta(minutes=10)
    t15 = START + timedelta(minutes=15)
    accepted = {
        ("^AXJO", START): _candidate(START, close=9101.0, offset=41),
        ("^AXJO", t10): _candidate(t10, close=9101.0, offset=41),
        ("^AXJO", t15): _candidate(t15, close=9101.0, offset=50),
    }
    update = _candidate(START, close=9110.0, offset=100)
    insert = _candidate(t5, close=9102.0, offset=101)
    noop = _candidate(t10, close=9101.0, offset=41)
    stale = _candidate(t15, close=9100.0, offset=10)
    preview = preview_backfill_conflicts(
        [update, insert, noop, stale], accepted
    )
    assert preview["would_change_count"] == 1
    assert preview["insert_count"] == 1
    assert preview["noop_count"] == 1
    assert preview["stale_count"] == 1
    assert preview["conflict_count"] == 0
    change = preview["would_change"][0]
    assert change["symbol"] == "^AXJO"
    assert change["before"]["close"] == 9101.0
    assert change["after"]["close"] == 9110.0
    assert change["before"]["offset"] == 41
    assert change["after"]["offset"] == 100


def test_execute_backfill_dry_run_includes_conflict_preview() -> None:
    """Dry-run returns the conflict preview and writes nothing."""
    plan = build_backfill_plan(
        source="yahoo", symbol="^AXJO", start=START, end=END, incident_id=None
    )
    preview = {
        "would_change": [
            {
                "symbol": "^AXJO",
                "bar_ts": START.isoformat(),
                "resolution": "update",
                "before": {"close": 9101.0, "offset": 41},
                "after": {"close": 9110.0, "offset": -1, "topic": "yahoo"},
            }
        ],
        "would_change_count": 1,
        "insert_count": 0,
        "noop_count": 0,
        "stale_count": 0,
        "conflict_count": 0,
        "conflicts": [],
    }
    writes: list = []
    out = execute_backfill(
        plan,
        catalog="asx_dev",
        read_source=lambda p: _source_read([START]),
        merge_silver_fn=lambda *a, **kw: {"inserts": 1},
        apply_gold_fn=lambda c: {"gate_status": "PASS"},
        write_run_fn=writes.append,
        existing_runs=[],
        preview_fn=lambda read: preview,
    )
    assert out["mode"] == "dry_run"
    assert out["conflict_preview"] == preview
    assert out["writes"] == []
    assert writes == []


def test_execute_backfill_execute_records_override_before_after() -> None:
    """The SUCCEEDED run row records the override's before/after."""
    plan = _approved_plan()
    writes: list = []
    preview = {
        "would_change": [
            {
                "symbol": "^AXJO",
                "bar_ts": START.isoformat(),
                "resolution": "update",
                "before": {
                    "close": 9101.0,
                    "offset": 41,
                    "topic": "asx_index_5m",
                },
                "after": {
                    "close": 9110.0,
                    "offset": -1,
                    "topic": "yahoo",
                },
            }
        ],
        "would_change_count": 1,
        "insert_count": 0,
        "noop_count": 0,
        "stale_count": 0,
        "conflict_count": 0,
        "conflicts": [],
    }
    out = execute_backfill(
        plan,
        catalog="asx_dev",
        read_source=lambda p: _source_read([START]),
        merge_silver_fn=lambda batch, catalog, **kw: {
            "inserts": 0,
            "updates": 1,
            "quarantine": 0,
        },
        apply_gold_fn=lambda c: {"gate_status": "PASS"},
        write_run_fn=writes.append,
        existing_runs=[],
        preview_fn=lambda read: preview,
    )
    assert out["conflict_preview"] == preview
    assert writes[-1]["status"] == "SUCCEEDED"
    assert "close 9101.0->9110.0" in writes[-1]["details"]
    assert "source yahoo" in writes[-1]["details"]
