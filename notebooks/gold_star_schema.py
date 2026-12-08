# Databricks notebook source
# Phase 1 stub: Silver CDF -> Gold fact / daily / dimensions.
# Implemented in Phase 3 (Transformation).
# Thin entrypoint only — shared logic lives in src/asx_index/.

# COMMAND ----------

# Widgets: env (dev)
dbutils.widgets.text("env", "dev")

# COMMAND ----------

# TODO (Phase 3): incremental batch via Silver CDF + ops.watermarks,
# idempotent MERGE into fact_asx_index_5m and agg_daily_asx_index.
raise NotImplementedError("gold_star_schema is implemented in Phase 3")
