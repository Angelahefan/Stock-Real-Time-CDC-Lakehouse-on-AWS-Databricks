# Databricks notebook source
# Phase 1 stub: Silver -> Gold MA5/MA20.
# Implemented in Phase 3 (Transformation).
# NOTE: MA is a CDF incremental BATCH (hourly) in Phase 3, NOT a continuous
# streaming job. This file is named gold_streaming_aggregates.py for
# continuity with the ShopStream reference only — do not run it as a
# continuous stream.
# Thin entrypoint only — shared logic lives in src/asx_index/.

# COMMAND ----------

# Widgets: env (dev)
dbutils.widgets.text("env", "dev")

# COMMAND ----------

# TODO (Phase 3): rolling 5 / 20 observed bars on close via one shared
# incremental recomputation function; MA5 NULL until 5 closes, MA20 NULL
# until 20 closes; no partial-window averages.
raise NotImplementedError("gold_streaming_aggregates is implemented in Phase 3")
