"""Phase 5 audit M1: writers must pass explicit StructType schemas.

A batch whose optional columns are all None would otherwise infer
NullType for those columns and fail (or silently mistype) on the
real Delta write. These tests prove — via a fake Spark that records
the schema passed to ``createDataFrame`` — that every writer in the
Gold publish path passes an explicit, fully typed schema.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql.types import StructType

from asx_index.dq import GateDecision
from asx_index.ops import (
    write_dq_results,
    write_gate_result,
    write_pipeline_run,
    write_quarantine_rows,
)
from asx_index.schema import (
    DAILY_CANDIDATE_SCHEMA,
    DQ_RESULTS_SCHEMA,
    FACT_CANDIDATE_SCHEMA,
    GATE_RESULT_SCHEMA,
    MA_CANDIDATE_SCHEMA,
    PIPELINE_RUNS_SCHEMA,
    QUARANTINE_SCHEMA,
    SILVER_WINNERS_SCHEMA,
    WORK_ITEM_SCHEMA,
)
from asx_index.tables import (
    SilverCandidate,
    _merge_daily_rows,
    _merge_fact_snapshot,
    _merge_ma_rows,
    _merge_winners,
    _merge_work_items,
)


class _RecordingDF:
    def __init__(self, rows, schema):
        self.rows = rows
        self.schema = schema
        self.views: list[str] = []

    def createOrReplaceTempView(self, name: str) -> None:
        self.views.append(name)


class _RecordingSpark:
    """Fake Spark that records every createDataFrame call + SQL."""

    def __init__(self) -> None:
        self.dataframes: list[_RecordingDF] = []
        self.sql_calls: list[str] = []

    def createDataFrame(self, rows, schema=None):
        df = _RecordingDF(rows, schema)
        self.dataframes.append(df)
        return df

    def sql(self, query: str):
        self.sql_calls.append(query)
        return _RecordingDF([], None)


def _field_types(schema: StructType) -> dict[str, str]:
    return {f.name: type(f.dataType).__name__ for f in schema.fields}


# ---------------------------------------------------------------------------
# ops.py writers
# ---------------------------------------------------------------------------


def test_write_pipeline_run_passes_explicit_schema() -> None:
    """All-None optional columns (ended_at, error_code, error_message)
    still produce the declared types, not NullType."""
    spark = _RecordingSpark()
    write_pipeline_run(
        spark,
        "asx_dev",
        {
            "run_id": "replay-1",
            "attempt_id": 1,
            "pipeline": "asx_index",
            "task": "historical_backfill",
            "status": "STARTED",
            "started_at": datetime(2026, 12, 10, tzinfo=UTC),
            "ended_at": None,
            "rows_in": 0,
            "rows_out": 0,
            "rows_rejected": 0,
            "error_code": None,
            "error_message": None,
        },
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == PIPELINE_RUNS_SCHEMA
    types = _field_types(schema)
    assert types["ended_at"] == "TimestampType"
    assert types["error_code"] == "StringType"
    assert types["error_message"] == "StringType"
    assert "MERGE INTO asx_dev.ops.pipeline_runs" in spark.sql_calls[0]


def test_write_gate_result_passes_explicit_schema() -> None:
    """published_at is always None on this write — it must still be
    a TimestampType column, not NullType."""
    spark = _RecordingSpark()
    write_gate_result(
        spark,
        "asx_dev",
        GateDecision(
            consumer="gold_fact",
            version_start=1,
            version_end=2,
            candidate_id="c1",
            gate_id="g1",
            status="PASS",
            evaluated_at=datetime(2026, 12, 10, tzinfo=UTC),
        ),
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == GATE_RESULT_SCHEMA
    assert _field_types(schema)["published_at"] == "TimestampType"
    assert spark.dataframes[0].rows[0]["published_at"] is None


def test_write_quarantine_rows_passes_explicit_schema() -> None:
    """reprocessed_at is always None on first write."""
    spark = _RecordingSpark()
    write_quarantine_rows(
        spark,
        "asx_dev",
        [
            {
                "quarantine_id": "q1",
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 1,
                "raw_value": b"{}",
                "failed_rules": "bad_rule",
                "error_details": "bad",
                "detected_at": datetime(2026, 12, 10, tzinfo=UTC),
                "status": "NEW",
                "reprocessed_at": None,
            }
        ],
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == QUARANTINE_SCHEMA
    assert _field_types(schema)["reprocessed_at"] == "TimestampType"


def test_write_dq_results_passes_explicit_schema() -> None:
    """run_id is usually None — it must still be a StringType."""
    spark = _RecordingSpark()
    write_dq_results(
        spark,
        "asx_dev",
        [
            {
                "evaluation_id": "e1",
                "run_id": None,
                "dataset": "asx_dev.silver.asx_index_5m",
                "rule_name": "valid_bar",
                "evaluated_rows": 1,
                "failed_rows": 0,
                "rejected_rows": 0,
                "evaluated_at": datetime(2026, 12, 10, tzinfo=UTC),
                "status": "PASS",
            }
        ],
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == DQ_RESULTS_SCHEMA
    assert _field_types(schema)["run_id"] == "StringType"


# ---------------------------------------------------------------------------
# tables.py merges (Silver + Gold publish path)
# ---------------------------------------------------------------------------


def test_merge_winners_passes_explicit_schema_with_marker() -> None:
    """All-None volume / kafka_timestamp / override_replay_id stay
    typed, and the durable override marker is written."""
    spark = _RecordingSpark()
    now = datetime(2026, 12, 10, tzinfo=UTC)
    winner = SilverCandidate(
        symbol="^AXJO",
        bar_ts=datetime(2026, 12, 10, 0, 0, tzinfo=UTC),
        open=9100.0,
        high=9110.0,
        low=9090.0,
        close=9105.0,
        volume=None,
        topic="yahoo",
        partition=0,
        offset=-1,
        kafka_timestamp=None,
        override_replay_id="INC-1",
    )
    _merge_winners(spark, "asx_dev", [winner], now)
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == SILVER_WINNERS_SCHEMA
    types = _field_types(schema)
    assert types["volume"] == "LongType"
    assert types["kafka_timestamp"] == "TimestampType"
    assert types["override_replay_id"] == "StringType"
    row = spark.dataframes[0].rows[0]
    assert row[13] == "INC-1"  # override_replay_id is the last column
    assert row[6] is None  # volume
    assert "MERGE INTO asx_dev.silver.asx_index_5m" in spark.sql_calls[0]


def test_merge_work_items_passes_explicit_schema() -> None:
    """The nullable audit columns are usually all None in a batch."""
    spark = _RecordingSpark()
    _merge_work_items(
        spark,
        "asx_dev",
        [
            {
                "work_item_id": "w1",
                "symbol": "^AXJO",
                "bar_ts": datetime(2026, 12, 10, 0, 0, tzinfo=UTC),
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 1,
                "detected_at": datetime(2026, 12, 10, tzinfo=UTC),
                "status": "PENDING",
                "approved_by": None,
                "replay_run_id": None,
                "completed_at": None,
                "error_details": None,
            }
        ],
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == WORK_ITEM_SCHEMA
    types = _field_types(schema)
    assert types["approved_by"] == "StringType"
    assert types["replay_run_id"] == "StringType"
    assert types["completed_at"] == "TimestampType"
    assert types["error_details"] == "StringType"


def test_merge_daily_rows_passes_explicit_schema() -> None:
    """Daily volume is None whenever any contributing bar's volume
    is missing — the normal case for an index."""
    spark = _RecordingSpark()
    _merge_daily_rows(
        spark,
        "asx_dev",
        [
            {
                "symbol": "^AXJO",
                "trading_date": datetime(2026, 12, 10, tzinfo=UTC).date(),
                "open": 9100.0,
                "high": 9110.0,
                "low": 9090.0,
                "close": 9105.0,
                "volume": None,
                "volume_data_complete": False,
            }
        ],
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == DAILY_CANDIDATE_SCHEMA
    assert _field_types(schema)["volume"] == "LongType"


def test_merge_ma_rows_passes_explicit_schema() -> None:
    """MA5/MA20 are None for every row during warm-up."""
    spark = _RecordingSpark()
    _merge_ma_rows(
        spark,
        "asx_dev",
        [
            {
                "symbol": "^AXJO",
                "bar_ts": datetime(2026, 12, 10, 0, 0, tzinfo=UTC),
                "ma5": None,
                "ma20": None,
            }
        ],
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == MA_CANDIDATE_SCHEMA
    types = _field_types(schema)
    assert types["ma5"] == "DoubleType"
    assert types["ma20"] == "DoubleType"


def test_merge_fact_snapshot_passes_explicit_schema() -> None:
    """Fact volume is None for every bar of an index."""
    spark = _RecordingSpark()
    _merge_fact_snapshot(
        spark,
        "asx_dev",
        [
            {
                "symbol": "^AXJO",
                "bar_ts": datetime(2026, 12, 10, 0, 0, tzinfo=UTC),
                "open": 9100.0,
                "high": 9110.0,
                "low": 9090.0,
                "close": 9105.0,
                "volume": None,
                "topic": "asx_index_5m",
                "partition": 0,
                "offset": 41,
                "fingerprint": "fp1",
            }
        ],
    )
    assert len(spark.dataframes) == 1
    schema = spark.dataframes[0].schema
    assert schema == FACT_CANDIDATE_SCHEMA
    assert _field_types(schema)["volume"] == "LongType"
    assert "MERGE INTO asx_dev.gold.fact_asx_index_5m" in spark.sql_calls[0]


def test_writer_schemas_match_target_table_columns() -> None:
    """The declared schemas carry exactly the target table's columns,
    in order — a drift here would break the MERGE ... INSERT *."""
    assert [f.name for f in SILVER_WINNERS_SCHEMA.fields] == [
        "symbol",
        "bar_ts",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "ingested_at",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "fingerprint",
        "override_replay_id",
    ]
    assert [f.name for f in FACT_CANDIDATE_SCHEMA.fields] == [
        "symbol",
        "bar_ts",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "topic",
        "partition",
        "offset",
        "fingerprint",
    ]
    assert [f.name for f in MA_CANDIDATE_SCHEMA.fields] == [
        "symbol",
        "bar_ts",
        "ma5",
        "ma20",
    ]
