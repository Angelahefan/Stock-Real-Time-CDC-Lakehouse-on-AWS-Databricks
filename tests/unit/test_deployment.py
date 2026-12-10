"""Phase 7 (DEP2/DEP3/DEP5): bundle YAML, deployment checks, integration entrypoint.

- DEP2: databricks.yml is dev-only with a stable root; every job in
  resources/asx_index.jobs.yml runs on serverless compute (the
  workspace rejects job clusters), has bundle-relative paths, and
  the backfill job is unscheduled with a dry-run default.
- DEP3: ops/run_integration_test.py passes against a fake Spark and
  fails visibly when an Ops table is missing or Bronze is absent.
- DEP5: no .withWatermark() anywhere in src/, notebooks/ or ops/;
  the 30m/24h routing, DQ separation and backfill authorisation are
  exercised through the entrypoint's own checks.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ops"))

import backfill_replay
import run_integration_test

from asx_index.config import load_config
from asx_index.ops import exit_with_code

REPO = Path(__file__).resolve().parents[2]

EXPECTED_JOBS = {
    "asx_bronze_stream",
    "asx_silver_stream",
    "asx_gold_batch",
    "asx_monitoring",
    "asx_eod_reconciliation",
    "asx_historical_backfill",
    "asx_integration_test",
}


def _load_bundle() -> dict:
    return yaml.safe_load((REPO / "databricks.yml").read_text(encoding="utf-8"))


def _load_jobs() -> dict:
    return yaml.safe_load(
        (REPO / "resources" / "asx_index.jobs.yml").read_text(encoding="utf-8")
    )


def _jobs() -> dict:
    return _load_jobs()["resources"]["jobs"]


# ---------------------------------------------------------------------------
# DEP2: bundle YAML
# ---------------------------------------------------------------------------


def test_bundle_is_dev_only_with_stable_root() -> None:
    bundle = _load_bundle()
    assert bundle["bundle"]["name"] == "asx_index"
    assert bundle["include"] == ["resources/*.yml"]
    assert set(bundle["targets"]) == {"dev"}, "only the dev target may exist"
    dev = bundle["targets"]["dev"]
    assert dev["mode"] == "development"
    root = dev["workspace"]["root_path"]
    assert root.endswith("/.bundle/asx_index/dev")
    assert dev["variables"]["catalog"] == "asx_dev"


def test_all_seven_jobs_present() -> None:
    assert set(_jobs()) == EXPECTED_JOBS


def test_backfill_has_no_schedule_and_defaults_to_dry_run() -> None:
    job = _jobs()["asx_historical_backfill"]
    assert "schedule" not in job, "backfill must never be scheduled"
    assert "continuous" not in job
    task = job["tasks"][0]
    params = task["spark_python_task"]["parameters"]
    assert "--dry-run" in params
    assert "--execute" not in params
    assert job["max_concurrent_runs"] == 1


def test_no_job_clusters_serverless_everywhere() -> None:
    # 2026-12-10 deploy discovery: the workspace is serverless-only;
    # `bundle deploy` rejects any job cluster ("Only serverless
    # compute is supported in the workspace"). Notebook tasks run on
    # serverless by omitting cluster config; Python tasks need
    # environment_key plus a job-level environments entry
    # (environment_version 2). resources/cluster_policy.json is an
    # unused artifact from the earlier classic-cluster design.
    for key, job in _jobs().items():
        assert "job_clusters" not in job, f"{key} still defines clusters"
        for task in job["tasks"]:
            assert "job_cluster_key" not in task, f"{key}/{task['task_key']}"
            assert "new_cluster" not in task, f"{key}/{task['task_key']}"
            assert "existing_cluster_id" not in task, f"{key}/{task['task_key']}"
            if "spark_python_task" in task:
                assert task.get("environment_key") == "default", (
                    f"{key}/{task['task_key']}: Python task needs "
                    "environment_key for serverless"
                )
        if any("spark_python_task" in t for t in job["tasks"]):
            envs = {e["environment_key"]: e for e in job.get("environments", [])}
            assert "default" in envs, f"{key} has Python tasks but no environment"
            assert envs["default"]["spec"]["environment_version"] == "2"


def test_notebook_and_python_paths_are_bundle_relative() -> None:
    # Paths in resources/asx_index.jobs.yml resolve relative to that
    # file's directory (resources/), the way the Databricks CLI resolves
    # them — a plain "notebooks/..." would look for
    # resources/notebooks/... and fail bundle validate (2026-12-10).
    resources_dir = REPO / "resources"
    for key, job in _jobs().items():
        for task in job["tasks"]:
            if "notebook_task" in task:
                path = task["notebook_task"]["notebook_path"]
                assert not path.startswith("/"), f"{key}: absolute {path}"
                assert path.endswith(".py"), f"{key}: {path} needs .py"
                assert (resources_dir / path).exists(), f"{key}: {path}"
            if "spark_python_task" in task:
                path = task["spark_python_task"]["python_file"]
                assert not path.startswith("/"), f"{key}: absolute {path}"
                assert (resources_dir / path).exists(), f"{key}: {path}"


def test_monitoring_and_eod_schedules_are_sydney() -> None:
    for key in ("asx_monitoring", "asx_eod_reconciliation"):
        job = _jobs()[key]
        assert job["schedule"]["timezone_id"] == "Australia/Sydney"
        assert job["max_concurrent_runs"] == 1


def test_gold_batch_is_hourly_and_serialized() -> None:
    job = _jobs()["asx_gold_batch"]
    assert job["schedule"]["quartz_cron_expression"] == "0 0 * ? * *"
    assert job["schedule"]["timezone_id"] == "Australia/Sydney"
    assert job["max_concurrent_runs"] == 1
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert set(tasks) == {"gold_star_schema", "gold_streaming_aggregates"}
    assert tasks["gold_streaming_aggregates"]["depends_on"] == [
        {"task_key": "gold_star_schema"}
    ]


def test_streaming_jobs_are_scheduled_available_now() -> None:
    # Serverless cannot run continuous triggers (observed 2026-12-09),
    # so the deployed streams are scheduled available_now micro-batches
    # every 5 minutes during the Sydney session (2026-12-10 deploy).
    # Checkpoints persist across runs, so each run picks up where the
    # last left off.
    for key in ("asx_bronze_stream", "asx_silver_stream"):
        job = _jobs()[key]
        assert job["max_concurrent_runs"] == 1
        assert (
            job["schedule"]["quartz_cron_expression"]
            == "0 0/5 10-16 ? * MON-FRI"
        )
        assert job["schedule"]["timezone_id"] == "Australia/Sydney"
        params = job["tasks"][0]["notebook_task"]["base_parameters"]
        assert params["mode"] == "available_now"
        assert params["env"] == "dev"


def test_integration_job_is_a_real_entrypoint_not_a_pytest_file() -> None:
    job = _jobs()["asx_integration_test"]
    assert job["max_concurrent_runs"] == 1
    assert len(job["tasks"]) == 1
    task = job["tasks"][0]
    assert "notebook_task" not in task, "must not point at a pytest file"
    python_task = task["spark_python_task"]
    assert python_task["python_file"] == "../ops/run_integration_test.py"
    params = python_task["parameters"]
    assert params == [
        "--catalog",
        "asx_dev",
        "--test-schema",
        "integration_test",
    ]


# ---------------------------------------------------------------------------
# DEP5: watermark guard across src/, notebooks/ and ops/
# ---------------------------------------------------------------------------


def test_no_withwatermark_anywhere() -> None:
    """DEP5: the entrypoint's own AST guard scans the real repo tree."""
    result = run_integration_test._check_no_watermark_guard(REPO)
    assert result["ok"] is True, result["detail"]


def test_integration_entrypoint_executes_without___file__() -> None:
    """DEP3: the entrypoint must survive Databricks serverless
    execution, which runs the script via exec() with no __file__ in
    the namespace. The deployed job failed on this 2026-12-10
    (NameError at the old `Path(__file__).resolve().parent` line).
    Importing the module in a test defines __file__, so it cannot
    catch this — exec the source the way the runtime does."""
    source = (REPO / "ops" / "run_integration_test.py").read_text(
        encoding="utf-8"
    )
    namespace: dict = {"__name__": "exec_check_not_main"}
    assert "__file__" not in namespace
    exec(compile(source, "run_integration_test.py", "exec"), namespace)  # noqa: S102 - the point of this test is to exec the file the way Databricks serverless does
    # Module-level code ran: imports resolved and the ops dir is on
    # sys.path, so `backfill_replay` (imported by the entrypoint) is
    # importable from the same path setup.
    assert "backfill_replay" in namespace
    assert namespace["EXPECTED_OPS_TABLES"]


def test_exit_with_code_script_mode() -> None:
    """Plain `python ops/x.py` runs need SystemExit so the shell sees
    the exit code."""
    with pytest.raises(SystemExit) as excinfo:
        exit_with_code(0, is_script=True)
    assert excinfo.value.code == 0
    with pytest.raises(SystemExit) as excinfo:
        exit_with_code(2, is_script=True)
    assert excinfo.value.code == 2


def test_exit_with_code_exec_mode() -> None:
    """Under Databricks serverless exec() there is no __file__ and a
    raised SystemExit — even 0 — fails the task (2026-12-10: the
    integration-test job failed with `SystemExit: 0` although all 8
    checks had passed). Success returns normally; failure raises
    RuntimeError so the task still fails visibly."""
    assert exit_with_code(0, is_script=False) is None
    with pytest.raises(RuntimeError, match="exited with code 1"):
        exit_with_code(1, is_script=False)


def test_no_bare_system_exit_in_ops_entrypoints() -> None:
    """Every ops entrypoint must exit via exit_with_code: a bare
    `raise SystemExit(main())` fails the deployed task even when
    main() returns 0 (2026-12-10 integration-test run)."""
    for path in sorted((REPO / "ops").glob("*.py")):
        text = path.read_text(encoding="utf-8")
        assert "raise SystemExit(main())" not in text, path.name
    entrypoints = [
        "backfill_replay.py",
        "checkpoint_recovery.py",
        "dq_gate.py",
        "freshness_checks.py",
        "pipeline_integrity_checks.py",
        "quarantine_review.py",
        "recon_eod.py",
        "rollback_restore.py",
        "run_integration_test.py",
    ]
    for name in entrypoints:
        text = (REPO / "ops" / name).read_text(encoding="utf-8")
        assert (
            'exit_with_code(main(), is_script="__file__" in globals())'
            in text
        ), name


# ---------------------------------------------------------------------------
# DEP3: ops/run_integration_test.py against a fake Spark
# ---------------------------------------------------------------------------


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


class _FakeDF:
    def __init__(self, rows):
        self._rows = rows

    def createOrReplaceTempView(self, name):
        return None


class _FakeSpark:
    """Records SQL; answers SHOW TABLES, COUNT and Bronze reads."""

    def __init__(self, *, bronze_present=True, ops_tables=None) -> None:
        self.sql_calls: list[str] = []
        self.bronze_present = bronze_present
        self.ops_tables = (
            list(run_integration_test.EXPECTED_OPS_TABLES)
            if ops_tables is None
            else ops_tables
        )

    def sql(self, query: str):
        self.sql_calls.append(query)
        if "SHOW TABLES IN asx_dev.bronze" in query:
            rows = (
                [_FakeRow({"tableName": "kafka_asx_index"})]
                if self.bronze_present
                else []
            )
            return _FakeQueryResult(rows)
        if "SHOW TABLES IN asx_dev.ops" in query:
            return _FakeQueryResult(
                [_FakeRow({"tableName": t}) for t in self.ops_tables]
            )
        if "SELECT COUNT(*) AS n" in query:
            return _FakeQueryResult([_FakeRow({"n": 1})])
        return _FakeQueryResult([])

    def createDataFrame(self, rows, schema=None):
        return _FakeDF(list(rows))


@pytest.fixture
def fake_spark(monkeypatch):
    spark = _FakeSpark()
    monkeypatch.setattr(run_integration_test, "_get_spark", lambda: spark)
    monkeypatch.setattr(backfill_replay, "_get_spark", lambda: spark)
    return spark


def test_integration_main_all_checks_pass(fake_spark, capsys) -> None:
    rc = run_integration_test.main(["--catalog", "asx_dev"])
    out = capsys.readouterr().out
    assert rc == 0
    assert out.count("[PASS]") == 8
    assert "[FAIL]" not in out
    assert "integration test SUCCEEDED" in out
    # The scratch table was created, written and dropped again.
    joined = "\n".join(fake_spark.sql_calls)
    assert "CREATE SCHEMA IF NOT EXISTS asx_dev.integration_test" in joined
    assert "CREATE TABLE IF NOT EXISTS asx_dev.integration_test.smoke_test" in joined
    assert "DROP TABLE IF EXISTS asx_dev.integration_test.smoke_test" in joined
    # Exactly one audit row for the run itself.
    assert "MERGE INTO asx_dev.ops.pipeline_runs" in joined


def test_integration_main_fails_when_ops_table_missing(monkeypatch, capsys) -> None:
    spark = _FakeSpark(
        ops_tables=[
            t
            for t in run_integration_test.EXPECTED_OPS_TABLES
            if t != "alerts"
        ]
    )
    monkeypatch.setattr(run_integration_test, "_get_spark", lambda: spark)
    monkeypatch.setattr(backfill_replay, "_get_spark", lambda: spark)
    rc = run_integration_test.main(["--catalog", "asx_dev"])
    out = capsys.readouterr().out
    assert rc == 1
    assert "[FAIL] ops_tables_present" in out
    assert "missing Ops tables: alerts" in out
    assert "integration test FAILED" in out


def test_integration_main_skips_dry_run_when_bronze_missing(
    monkeypatch, capsys
) -> None:
    spark = _FakeSpark(bronze_present=False)
    monkeypatch.setattr(run_integration_test, "_get_spark", lambda: spark)
    monkeypatch.setattr(backfill_replay, "_get_spark", lambda: spark)
    rc = run_integration_test.main(["--catalog", "asx_dev"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "dry-run skipped: bronze.kafka_asx_index not created yet" in out
    assert "unapproved --execute rejected (exit 2)" in out


def test_backfill_authorization_check(fake_spark) -> None:
    result = run_integration_test._check_backfill_authorization(
        fake_spark, "asx_dev"
    )
    assert result["ok"] is True
    assert "unapproved --execute rejected (exit 2)" in result["detail"]
    assert "Bronze dry-run" in result["detail"]


def test_catalog_write_access_keeps_table_when_requested(fake_spark) -> None:
    result = run_integration_test._check_catalog_write_access(
        fake_spark, "asx_dev", "integration_test", keep=True
    )
    assert result["ok"] is True
    assert "(kept)" in result["detail"]
    assert not any(
        "DROP TABLE IF EXISTS asx_dev.integration_test.smoke_test" in q
        for q in fake_spark.sql_calls
    )


def test_routing_and_dq_checks_use_repo_config() -> None:
    cfg = load_config(REPO / "config" / "asx_index.json")
    routing = run_integration_test._check_routing_boundaries(cfg)
    assert routing["ok"] is True
    assert "exactly 30m effective=normal" in routing["detail"]
    assert "just over 24h effective=historical_pending" in routing["detail"]
    separation = run_integration_test._check_dq_separation(cfg)
    assert separation["ok"] is True
    assert "disposition=valid" in separation["detail"]


def test_config_check_rejects_wrong_values(tmp_path) -> None:
    bad = tmp_path / "asx_index.json"
    bad.write_text(
        json.dumps(
            {
                "symbol": "^AXJO",
                "interval": "5m",
                "timezone": "Australia/Sydney",
                "session_start": "10:00",
                "session_end": "16:00",
                "kafka_topic": "asx_index_5m",
                "catalog": "asx_dev",
                "schemas": {
                    "bronze": "bronze",
                    "silver": "silver",
                    "gold": "gold",
                    "ops": "ops",
                },
                "dedup_keys": ["symbol", "bar_ts"],
                "volume_null_policy": "preserve_null",
                "streaming_lateness_minutes": 15,
                "automatic_late_processing_hours": 24,
                "historical_backfill_enabled": True,
            }
        ),
        encoding="utf-8",
    )
    result = run_integration_test._check_late_arrival_config(bad)
    assert result["ok"] is False
    assert "streaming_lateness_minutes=15" in result["detail"]


def test_dry_run_interval_is_two_hours_floored_to_five_minutes() -> None:
    now = datetime(2026, 12, 10, 9, 37, 22, tzinfo=UTC)
    start, end = run_integration_test._dry_run_interval(now)
    assert start == "2026-12-10T07:35:00Z"
    assert end == "2026-12-10T09:35:00Z"


def test_no_watermark_guard_detects_a_violation(tmp_path) -> None:
    (tmp_path / "ops").mkdir()
    (tmp_path / "ops" / "bad.py").write_text(
        "df.withWatermark('ts', '10 minutes')\n", encoding="utf-8"
    )
    for sub in ("src/asx_index", "notebooks"):
        (tmp_path / sub).mkdir(parents=True)
    result = run_integration_test._check_no_watermark_guard(tmp_path)
    assert result["ok"] is False
    assert "bad.py" in result["detail"]
