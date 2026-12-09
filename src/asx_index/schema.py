"""Canonical OHLCV schema for the ASX 200 5-minute index pipeline.

Phase 1: this module is real and tested. Parsing converts source timestamps
to UTC; the schema alone does not normalise timezones.

One row per (symbol, bar_ts). Missing source volume stays NULL — never invent
a zero.
"""

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

OHLCV_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("bar_ts", TimestampType(), nullable=False),
        StructField("open", DoubleType(), nullable=False),
        StructField("high", DoubleType(), nullable=False),
        StructField("low", DoubleType(), nullable=False),
        StructField("close", DoubleType(), nullable=False),
        StructField("volume", LongType(), nullable=True),
    ]
)


def get_schema() -> StructType:
    """Return the canonical OHLCV schema."""
    return OHLCV_SCHEMA


# ---------------------------------------------------------------------------
# Explicit writer schemas (Phase 5 audit, M1).
#
# ``spark.createDataFrame`` infers NullType for a column whose values
# are all None in the batch (e.g. ``published_at`` is always None when
# a gate decision is first written, ``volume`` is None for every bar
# of an index, ``ma5``/``ma20`` are None during warm-up) and the
# MERGE/INSERT against the typed Delta column then fails. Every
# writer below passes one of these schemas (types, not just names)
# so an all-None column keeps its declared type. Field order matches
# the target table DDL in ``tables.ensure_tables`` / ``ops``.
# ---------------------------------------------------------------------------

PIPELINE_RUNS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), nullable=False),
        StructField("attempt_id", StringType(), nullable=False),
        StructField("pipeline", StringType(), nullable=False),
        StructField("task", StringType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("started_at", TimestampType(), nullable=False),
        StructField("ended_at", TimestampType(), nullable=True),
        StructField("rows_in", LongType(), nullable=True),
        StructField("rows_out", LongType(), nullable=True),
        StructField("rows_rejected", LongType(), nullable=True),
        StructField("error_code", StringType(), nullable=True),
        StructField("error_message", StringType(), nullable=True),
    ]
)

GATE_RESULT_SCHEMA = StructType(
    [
        StructField("gate_id", StringType(), nullable=False),
        StructField("consumer_name", StringType(), nullable=False),
        StructField("source_version_start", LongType(), nullable=False),
        StructField("source_version_end", LongType(), nullable=False),
        StructField("candidate_id", StringType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("evaluated_at", TimestampType(), nullable=False),
        StructField("published_at", TimestampType(), nullable=True),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("quarantine_id", StringType(), nullable=False),
        StructField("topic", StringType(), nullable=True),
        StructField("partition", IntegerType(), nullable=True),
        StructField("offset", LongType(), nullable=True),
        StructField("raw_value", BinaryType(), nullable=True),
        StructField("failed_rules", ArrayType(StringType()), nullable=True),
        StructField("error_details", StringType(), nullable=True),
        StructField("detected_at", TimestampType(), nullable=True),
        StructField("status", StringType(), nullable=True),
        StructField("reprocessed_at", TimestampType(), nullable=True),
    ]
)

DQ_RESULTS_SCHEMA = StructType(
    [
        StructField("evaluation_id", StringType(), nullable=False),
        StructField("run_id", StringType(), nullable=True),
        StructField("dataset", StringType(), nullable=False),
        StructField("rule_name", StringType(), nullable=False),
        StructField("evaluated_rows", LongType(), nullable=False),
        StructField("failed_rows", LongType(), nullable=False),
        StructField("rejected_rows", LongType(), nullable=False),
        StructField("evaluated_at", TimestampType(), nullable=False),
        StructField("status", StringType(), nullable=False),
    ]
)

WORK_ITEM_SCHEMA = StructType(
    [
        StructField("work_item_id", StringType(), nullable=False),
        StructField("symbol", StringType(), nullable=False),
        StructField("bar_ts", TimestampType(), nullable=False),
        StructField("topic", StringType(), nullable=False),
        StructField("partition", IntegerType(), nullable=False),
        StructField("offset", LongType(), nullable=False),
        StructField("detected_at", TimestampType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("approved_by", StringType(), nullable=True),
        StructField("replay_run_id", StringType(), nullable=True),
        StructField("completed_at", TimestampType(), nullable=True),
        StructField("error_details", StringType(), nullable=True),
    ]
)

SILVER_WINNERS_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("bar_ts", TimestampType(), nullable=False),
        StructField("open", DoubleType(), nullable=False),
        StructField("high", DoubleType(), nullable=False),
        StructField("low", DoubleType(), nullable=False),
        StructField("close", DoubleType(), nullable=False),
        StructField("volume", LongType(), nullable=True),
        StructField("ingested_at", TimestampType(), nullable=True),
        StructField("topic", StringType(), nullable=True),
        StructField("partition", IntegerType(), nullable=True),
        StructField("offset", LongType(), nullable=True),
        StructField("kafka_timestamp", TimestampType(), nullable=True),
        StructField("fingerprint", StringType(), nullable=True),
        # Durable approved-Yahoo-override marker (Phase 5 audit H1):
        # the replay id that wrote this row, or NULL for ordinary rows.
        StructField("override_replay_id", StringType(), nullable=True),
    ]
)

DAILY_CANDIDATE_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("trading_date", DateType(), nullable=False),
        StructField("open", DoubleType(), nullable=False),
        StructField("high", DoubleType(), nullable=False),
        StructField("low", DoubleType(), nullable=False),
        StructField("close", DoubleType(), nullable=False),
        StructField("volume", LongType(), nullable=True),
        StructField("volume_data_complete", BooleanType(), nullable=False),
        StructField("bar_count", IntegerType(), nullable=False),
    ]
)

FACT_CANDIDATE_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("bar_ts", TimestampType(), nullable=False),
        StructField("open", DoubleType(), nullable=False),
        StructField("high", DoubleType(), nullable=False),
        StructField("low", DoubleType(), nullable=False),
        StructField("close", DoubleType(), nullable=False),
        StructField("volume", LongType(), nullable=True),
        StructField("topic", StringType(), nullable=True),
        StructField("partition", IntegerType(), nullable=True),
        StructField("offset", LongType(), nullable=True),
        StructField("fingerprint", StringType(), nullable=True),
    ]
)

MA_CANDIDATE_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), nullable=False),
        StructField("bar_ts", TimestampType(), nullable=False),
        StructField("ma5", DoubleType(), nullable=True),
        StructField("ma20", DoubleType(), nullable=True),
    ]
)


# ---------------------------------------------------------------------------
# Explicit writer schemas (Phase 6 monitoring, ADR-005 §6.9–6.12).
#
# Same rule as the Phase 5 audit M1 fix: every monitoring writer
# passes one of these schemas so an all-None column (e.g. lag when
# there is no data, missing_bar_ts on an OK session) keeps its
# declared type instead of inferring NullType.
# ---------------------------------------------------------------------------

FRESHNESS_RESULT_SCHEMA = StructType(
    [
        StructField("check_id", StringType(), nullable=False),
        StructField("dataset", StringType(), nullable=False),
        StructField("checked_at", TimestampType(), nullable=False),
        StructField("last_event_ts", TimestampType(), nullable=True),
        StructField("last_ingested_at", TimestampType(), nullable=True),
        StructField("lag_minutes", DoubleType(), nullable=True),
        StructField("sla_minutes", IntegerType(), nullable=False),
        StructField("status", StringType(), nullable=False),
    ]
)

INTEGRITY_RESULT_SCHEMA = StructType(
    [
        StructField("check_id", StringType(), nullable=False),
        StructField("dataset", StringType(), nullable=False),
        StructField("topic", StringType(), nullable=True),
        StructField("partition", IntegerType(), nullable=True),
        StructField("expected_offsets", LongType(), nullable=True),
        StructField("observed_offsets", LongType(), nullable=True),
        StructField("missing_offsets", LongType(), nullable=True),
        StructField("duplicate_business_keys", LongType(), nullable=True),
        StructField("checked_at", TimestampType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("details", StringType(), nullable=True),
    ]
)

RECON_RESULT_SCHEMA = StructType(
    [
        StructField("recon_id", StringType(), nullable=False),
        StructField("symbol", StringType(), nullable=False),
        StructField("trading_date_sydney", DateType(), nullable=False),
        StructField("session_type", StringType(), nullable=True),
        StructField("expected_count", IntegerType(), nullable=False),
        StructField("actual_distinct_count", IntegerType(), nullable=False),
        StructField("missing_bar_ts", ArrayType(TimestampType()), nullable=False),
        StructField(
            "unexpected_bar_ts", ArrayType(TimestampType()), nullable=False
        ),
        StructField("replay_run_id", StringType(), nullable=True),
        StructField("checked_at", TimestampType(), nullable=False),
        StructField("status", StringType(), nullable=False),
    ]
)

ALERT_SCHEMA = StructType(
    [
        StructField("alert_id", StringType(), nullable=False),
        StructField("dedup_key", StringType(), nullable=False),
        StructField("alert_type", StringType(), nullable=False),
        StructField("severity", StringType(), nullable=False),
        StructField("dataset", StringType(), nullable=True),
        StructField("first_seen_at", TimestampType(), nullable=False),
        StructField("last_seen_at", TimestampType(), nullable=False),
        StructField("occurrence_count", LongType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("run_id", StringType(), nullable=True),
        StructField("source_check_id", StringType(), nullable=True),
        StructField("message", StringType(), nullable=True),
        StructField("details", StringType(), nullable=True),
    ]
)

#: One row per (metric, check minute) in ``ops.monitoring_metrics``
#: (Phase 6 audit M1): the persisted lateness/backlog aggregation so
#: the numbers behind the alerts are queryable instead of computed
#: and discarded. ``metric_value`` is NULL for percentile metrics
#: with no sample yet.
MONITORING_METRIC_SCHEMA = StructType(
    [
        StructField("metric_id", StringType(), nullable=False),
        StructField("metric_name", StringType(), nullable=False),
        StructField("metric_value", DoubleType(), nullable=True),
        StructField("checked_at", TimestampType(), nullable=False),
        StructField("run_id", StringType(), nullable=True),
        StructField("details", StringType(), nullable=True),
    ]
)
