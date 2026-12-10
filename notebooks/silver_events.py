# Databricks notebook source
# Bronze -> Silver: Structured Streaming foreachBatch + idempotent MERGE.
# Thin entrypoint only — shared logic lives in src/asx_index/.
#
# NOTE: Silver correctness comes from foreachBatch + deterministic dedup
# + Delta MERGE on (symbol, bar_ts) — NOT from .withWatermark() and NOT
# from .dropDuplicates() as the only cross-batch protection (phase-3
# plan §5.2). Do not add a watermark here to "fix" dedup.

# COMMAND ----------

import sys
from pathlib import Path

spark = globals().get("spark")
dbutils = globals().get("dbutils")

# Resolve the repo root: DAB jobs run with the repo root as the working
# directory, but an ad-hoc run from a Databricks Git folder runs with the
# notebook's own directory (notebooks/) as cwd. Walk up from cwd to the
# ancestor that holds src/asx_index so imports work in both cases.
def _repo_root() -> Path:
    for candidate in (Path.cwd(), *Path.cwd().parents):
        if (candidate / "src" / "asx_index").is_dir():
            return candidate
    return Path.cwd()


sys.path.insert(0, str(_repo_root() / "src"))

# COMMAND ----------

# Widgets: env (dev), mode (continuous / available_now), catalog.
dbutils.widgets.text("env", "dev")
# Default available_now: ad-hoc runs on Serverless cannot use a
# ProcessingTime trigger; the DAB jobs pin mode=continuous via
# base_parameters in resources/asx_index.jobs.yml.
dbutils.widgets.text("mode", "available_now")
dbutils.widgets.text("catalog", "asx_dev")

# COMMAND ----------

from asx_index.tables import ensure_tables, merge_silver

ENV = dbutils.widgets.get("env")
MODE = dbutils.widgets.get("mode")
CATALOG = dbutils.widgets.get("catalog")

ensure_tables(spark, CATALOG)


def process_batch(batch_df, batch_id):
    """One Bronze micro-batch: parse, classify, dedup, MERGE to Silver."""
    # Pass the notebook session explicitly: on Serverless (Spark
    # Connect) the session cannot be derived from the batch DataFrame
    # (batch_df.sql_ctx silently resolves to a Column — see merge_silver).
    summary = merge_silver(batch_df, CATALOG, batch_id=batch_id, spark=spark)
    print(f"batch {batch_id}: {summary}")


writer = (
    spark.readStream.format("delta")
    .table(f"{CATALOG}.bronze.kafka_asx_index")
    .writeStream.foreachBatch(process_batch)
    .option(
        "checkpointLocation",
        f"/Volumes/{CATALOG}/ops/checkpoints/silver_events",
    )
)
if MODE == "available_now":
    writer = writer.trigger(availableNow=True)
else:
    writer = writer.trigger(processingTime="1 minute")
query = writer.start()
print(f"Silver stream started (env={ENV}, mode={MODE})")
if MODE == "available_now":
    query.awaitTermination()
