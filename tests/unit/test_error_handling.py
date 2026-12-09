"""Error taxonomy, bounded retries and pipeline_runs (Phase 5, EH2).

Pure-Python — no Spark/JVM needed for the taxonomy/retry/sanitize
rules. The Delta MERGE writers are exercised through the fake Spark
session below (records SQL, answers cursor/version/status queries),
so the idempotent attempt upsert is testable here; real Delta
behaviour is covered by the opt-in Databricks integration test.
"""

from __future__ import annotations

import io
from contextlib import redirect_stderr
from datetime import UTC, datetime

import pytest

from asx_index.dq import DataQualityError
from asx_index.errors import (
    CDF_GAP,
    CHECKPOINT_INVALID,
    DATA_CORRUPTION,
    DATA_INVALID,
    DELTA_CONFLICT,
    DQ_GATE_FAILURE,
    KAFKA_AUTH_CONFIG,
    SOURCE_TRANSIENT,
    STREAM_TRANSIENT,
    PipelineError,
    backoff_delay,
    classify_exception,
    is_transient_delta_error,
    retry_with_budget,
    sanitize_message,
    sanitize_metadata,
    severity_for,
    with_delta_retry,
)
from asx_index.ops import (
    log_run,
    pipeline_run_row,
    safe_log_run,
    write_pipeline_run,
)


# --- taxonomy ---------------------------------------------------------------
#
def test_retryable_codes_are_transient_only() -> None:
    from asx_index.errors import is_retryable

    retryable = {
        SOURCE_TRANSIENT,
        "KAFKA_TRANSIENT",
        STREAM_TRANSIENT,
        DELTA_CONFLICT,
    }
    for code in retryable:
        assert is_retryable(code) is True
    for code in (
        KAFKA_AUTH_CONFIG,
        CHECKPOINT_INVALID,
        DATA_INVALID,
        DQ_GATE_FAILURE,
        CDF_GAP,
        DATA_CORRUPTION,
    ):
        assert is_retryable(code) is False


def test_severity_mapping() -> None:
    assert severity_for(SOURCE_TRANSIENT) == "warning"
    assert severity_for(DATA_INVALID) == "error"
    assert severity_for(CDF_GAP) == "critical"
    assert severity_for(DATA_CORRUPTION) == "critical"
    assert severity_for("NO_SUCH_CODE") == "error"


def test_pipeline_error_carries_code_and_severity() -> None:
    err = PipelineError(CDF_GAP, "versions expired")
    assert err.error_code == CDF_GAP
    assert err.severity == "critical"
    assert err.retryable is False
    assert str(err) == "versions expired"
    with pytest.raises(ValueError, match="unknown error code"):
        PipelineError("NOPE", "bad")


def test_classify_exception() -> None:
    assert classify_exception(PipelineError(CDF_GAP, "gap")) == CDF_GAP
    assert classify_exception(ConnectionError("down")) == SOURCE_TRANSIENT
    assert classify_exception(TimeoutError("slow")) == SOURCE_TRANSIENT
    assert classify_exception(
        DataQualityError("DQ gate FAIL for gold_fact")
    ) == DQ_GATE_FAILURE
    assert classify_exception(DataQualityError("bad OHLC")) == DATA_INVALID
    assert classify_exception(RuntimeError("weird")) == "UNKNOWN_ERROR"


# --- sanitize -----------------------------------------------------------------
#
def test_sanitize_message_redacts_tokens_and_passwords() -> None:
    assert sanitize_message("token dapi0123456789abcdef0123456789ab") == (
        "token [REDACTED_TOKEN]"
    )
    assert sanitize_message('password="hunter2-secret"') == 'password=[REDACTED]'
    assert sanitize_message("sasl.password=abc12345;") == (
        "sasl.password=[REDACTED]"
    )
    assert sanitize_message("Authorization: Bearer abcdef") == (
        "Authorization: [REDACTED]"
    )
    assert sanitize_message("https://user:s3cretPass@host:9092/x") == (
        "https://user:[REDACTED]@host:9092/x"
    )
    # Ordinary text is untouched.
    assert sanitize_message("Kafka error: broker timeout") == (
        "Kafka error: broker timeout"
    )


def test_sanitize_message_redacts_env_secret_values() -> None:
    secret = "aiven-password-123"
    assert sanitize_message(
        f"failed with {secret} in the message", extra_secrets=(secret,)
    ) == "failed with [REDACTED] in the message"
    # Short values are not redacted (avoids blanking common words).
    assert sanitize_message("the word short is here", extra_secrets=("short",)) == (
        "the word short is here"
    )


def test_sanitize_metadata_redacts_secret_keys() -> None:
    cleaned = sanitize_metadata(
        {
            "error_code": SOURCE_TRANSIENT,
            "password": "hunter2-secret",
            "detail": "dapi0123456789abcdef0123456789ab seen",
        }
    )
    assert cleaned["password"] == "[REDACTED]"
    assert cleaned["detail"] == "[REDACTED_TOKEN] seen"
    assert cleaned["error_code"] == SOURCE_TRANSIENT


# --- retry --------------------------------------------------------------------
#
def test_retry_succeeds_after_transient_failures() -> None:
    calls = {"n": 0}
    delays: list[float] = []

    def flaky() -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("down")
        return "ok"

    assert (
        retry_with_budget(flaky, max_attempts=3, sleep=delays.append)
        == "ok"
    )
    assert calls["n"] == 3
    assert len(delays) == 2
    assert all(0 < d <= 31 for d in delays)


def test_retry_budget_counts_the_first_call() -> None:
    calls = {"n": 0}

    def always_fails() -> None:
        calls["n"] += 1
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        retry_with_budget(always_fails, max_attempts=3, sleep=lambda _: None)
    assert calls["n"] == 3  # exactly 3 total attempts, not 3 retries


def test_retry_fails_fast_on_permanent_error() -> None:
    calls = {"n": 0}

    def permanent() -> None:
        calls["n"] += 1
        raise PipelineError(KAFKA_AUTH_CONFIG, "bad credentials")

    with pytest.raises(PipelineError):
        retry_with_budget(
            permanent,
            max_attempts=5,
            retryable=lambda exc: isinstance(exc, PipelineError)
            and exc.retryable,
            sleep=lambda _: None,
        )
    assert calls["n"] == 1


def test_retry_raises_last_error_after_exhaustion() -> None:
    def fails() -> None:
        raise ConnectionError("third failure")

    with pytest.raises(ConnectionError, match="third failure"):
        retry_with_budget(fails, max_attempts=2, sleep=lambda _: None)


def test_retry_rejects_zero_attempts() -> None:
    with pytest.raises(ValueError, match="max_attempts"):
        retry_with_budget(lambda: None, max_attempts=0)


def test_backoff_delay_is_bounded() -> None:
    assert 2 < backoff_delay(1, jitter=lambda a, b: 0.5) <= 3
    assert 4 < backoff_delay(2, jitter=lambda a, b: 0.5) <= 5
    # Capped at 30s + jitter even for late attempts.
    assert 30 < backoff_delay(10, jitter=lambda a, b: 0.5) <= 31


def test_is_transient_delta_error() -> None:
    class ConcurrentAppendException(Exception):
        pass

    assert is_transient_delta_error(
        ConcurrentAppendException("ConcurrentAppendException: conflict")
    )
    assert is_transient_delta_error(
        RuntimeError("DeltaConcurrentModification: retry")
    )
    assert not is_transient_delta_error(
        PermissionError("Access denied: cannot write table")
    )
    assert not is_transient_delta_error(
        ValueError("AnalysisException: cannot resolve column")
    )
    assert is_transient_delta_error(
        PipelineError(DELTA_CONFLICT, "conflict")
    )
    assert not is_transient_delta_error(
        PipelineError(KAFKA_AUTH_CONFIG, "bad credentials")
    )


def test_with_delta_retry_retries_transient_only() -> None:
    calls = {"n": 0}

    @with_delta_retry(max_attempts=5, sleep=lambda _: None)
    def flaky_write() -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("ConcurrentAppendException: conflict")
        return "written"

    assert flaky_write() == "written"
    assert calls["n"] == 3

    calls["n"] = 0

    @with_delta_retry(max_attempts=5, sleep=lambda _: None)
    def permanent_write() -> None:
        calls["n"] += 1
        raise PermissionError("Access denied")

    with pytest.raises(PermissionError):
        permanent_write()
    assert calls["n"] == 1


# --- pipeline_runs ------------------------------------------------------------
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


class FakeSpark:
    """Records SQL; answers pipeline_runs lookups from stored rows."""

    def __init__(self):
        self.statements: list[str] = []
        self.views: dict[str, list] = {}
        self.runs: list[dict] = []

    def createDataFrame(self, rows, schema=None):
        return _FakeDF(self, list(rows))

    def sql(self, query):
        self.statements.append(query)
        if "MERGE INTO" in query and "pipeline_runs" in query:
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
        if "FROM" in query and "pipeline_runs" in query:
            return _FakeQueryResult([_FakeRow(r) for r in self.runs])
        return _FakeQueryResult([])

    def has(self, fragment: str) -> bool:
        return any(fragment in s for s in self.statements)


STARTED = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)


def test_pipeline_run_row_deterministic_attempt_id() -> None:
    row = pipeline_run_row(
        pipeline="asx_index",
        task="historical_backfill",
        status="STARTED",
        started_at=STARTED,
    )
    assert row["run_id"] == "asx_index:historical_backfill:2026-12-10T00:00:00Z"
    assert row["attempt_id"] == row["run_id"] + ":attempt-1"
    assert row["status"] == "STARTED"


def test_pipeline_run_row_rejects_unknown_status() -> None:
    with pytest.raises(ValueError, match="unknown pipeline_runs status"):
        pipeline_run_row(
            pipeline="asx_index",
            task="t",
            status="BOGUS",
            started_at=STARTED,
        )


def test_pipeline_run_row_sanitizes_error_message() -> None:
    row = pipeline_run_row(
        pipeline="asx_index",
        task="t",
        status="FAILED",
        started_at=STARTED,
        error_code=KAFKA_AUTH_CONFIG,
        error_message="auth failed dapi0123456789abcdef0123456789ab",
    )
    assert "[REDACTED_TOKEN]" in (row["error_message"] or "")
    assert "dapi" not in (row["error_message"] or "")


def test_write_pipeline_run_upserts_by_attempt_id() -> None:
    spark = FakeSpark()
    row = pipeline_run_row(
        pipeline="asx_index",
        task="historical_backfill",
        status="STARTED",
        started_at=STARTED,
        run_id="replay-1",
    )
    write_pipeline_run(spark, "asx_dev", row)
    assert len(spark.runs) == 1
    assert spark.runs[0]["status"] == "STARTED"
    # Same attempt, new status: replaces the row (one attempt, one row).
    write_pipeline_run(
        spark, "asx_dev", dict(row, status="SUCCEEDED")
    )
    assert len(spark.runs) == 1
    assert spark.runs[0]["status"] == "SUCCEEDED"
    # A new attempt is a new row: failure history is preserved.
    write_pipeline_run(
        spark,
        "asx_dev",
        pipeline_run_row(
            pipeline="asx_index",
            task="historical_backfill",
            status="STARTED",
            started_at=STARTED,
            run_id="replay-1",
            attempt=2,
        ),
    )
    assert len(spark.runs) == 2
    assert spark.has("MERGE INTO asx_dev.ops.pipeline_runs")


def test_log_run_writes_and_returns_row() -> None:
    spark = FakeSpark()
    row = log_run(
        spark,
        "asx_dev",
        "asx_index",
        "checkpoint_recovery",
        "SUCCEEDED",
        STARTED,
        run_id="recovery-1",
    )
    assert row["run_id"] == "recovery-1"
    assert len(spark.runs) == 1
    assert spark.has("CREATE TABLE IF NOT EXISTS asx_dev.ops.pipeline_runs")


def test_safe_log_run_never_masks_original_error() -> None:
    class BrokenSpark(FakeSpark):
        def sql(self, query):
            raise RuntimeError("Delta table missing dapi0123456789abcdef0123456789ab")

    err = io.StringIO()
    with redirect_stderr(err):
        result = safe_log_run(
            BrokenSpark(),
            "asx_dev",
            "asx_index",
            "t",
            "FAILED",
            STARTED,
        )
    assert result is None
    assert "dapi" not in err.getvalue()
    assert "[REDACTED_TOKEN]" in err.getvalue()
