# Databricks notebook source
# Phase 1 stub: Bronze -> Silver. Implemented in Phase 3 (Transformation).
# Thin entrypoint only — shared logic lives in src/asx_index/.

# COMMAND ----------

# Widgets: env (dev), mode (continuous / available_now)
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("mode", "continuous")

# COMMAND ----------

# TODO (Phase 3): read Bronze, parse with src/asx_index/parse.py, deduplicate on
# (symbol, bar_ts), idempotent MERGE into asx_dev.silver.asx_index_5m.
raise NotImplementedError("silver_events is implemented in Phase 3")
