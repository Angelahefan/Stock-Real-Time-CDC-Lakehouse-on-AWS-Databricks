# Databricks notebook source
# Phase 1 stub: Kafka -> Bronze. Implemented in Phase 3 (Transformation).
# Thin entrypoint only — shared logic lives in src/asx_index/.

# COMMAND ----------

# Widgets: env (dev), mode (continuous / available_now)
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("mode", "continuous")

# COMMAND ----------

# TODO (Phase 3): readStream Kafka topic asx_index_5m -> asx_dev.bronze.kafka_asx_index
# with a dedicated checkpoint under the ops.checkpoints volume.
raise NotImplementedError("bronze_kafka_stream is implemented in Phase 3")
