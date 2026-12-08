# Databricks notebook source
# Kafka -> Bronze: Structured Streaming append of raw Kafka records.
# Thin entrypoint only — shared logic lives in src/asx_index/.
#
# OPEN ITEM (T1, Phase 7): the Kafka bootstrap address must be reachable
# from the Databricks workspace. Pass it via the kafka_bootstrap_servers
# widget (or a secret scope). The Phase 2 local-dev default
# localhost:9092 does NOT apply on Databricks — a broker on Angela's
# laptop is not reachable from the workspace without network exposure.
# Do not hardcode a bootstrap address here.

# COMMAND ----------

import sys
from pathlib import Path

# Databricks runtime provides spark/dbutils; make them explicit so local
# lint (ruff) does not flag undefined names.
spark = globals().get("spark")
dbutils = globals().get("dbutils")

# Repo checkout root is the working directory for DAB/Git-folder jobs.
sys.path.insert(0, str(Path.cwd() / "src"))

# COMMAND ----------

# Widgets: env (dev), mode (continuous / available_now), catalog, topic,
# kafka_bootstrap_servers (required on Databricks — see header note).
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("mode", "continuous")
dbutils.widgets.text("catalog", "asx_dev")
dbutils.widgets.text("kafka_topic", "asx_index_5m")
dbutils.widgets.text("kafka_bootstrap_servers", "")

# COMMAND ----------

from asx_index.tables import ensure_tables

ENV = dbutils.widgets.get("env")
MODE = dbutils.widgets.get("mode")
CATALOG = dbutils.widgets.get("catalog")
TOPIC = dbutils.widgets.get("kafka_topic")
BOOTSTRAP = dbutils.widgets.get("kafka_bootstrap_servers")
if not BOOTSTRAP:
    raise ValueError(
        "kafka_bootstrap_servers widget is empty: set it to a broker "
        "reachable from this Databricks workspace (localhost:9092 only "
        "works for a broker on this same machine)."
    )

ensure_tables(spark, CATALOG)

stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)
bronze = stream.selectExpr(
    "key",
    "value",
    "topic",
    "partition",
    "offset",
    "timestamp",
    "timestampType",
    "current_timestamp() AS ingested_at",
)
writer = (
    bronze.writeStream.format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        f"/Volumes/{CATALOG}/ops/checkpoints/bronze_kafka",
    )
)
if MODE == "available_now":
    writer = writer.trigger(availableNow=True)
else:
    writer = writer.trigger(processingTime="30 seconds")
query = writer.toTable(f"{CATALOG}.bronze.kafka_asx_index")
print(f"Bronze stream started (env={ENV}, mode={MODE}, topic={TOPIC})")
if MODE == "available_now":
    query.awaitTermination()
