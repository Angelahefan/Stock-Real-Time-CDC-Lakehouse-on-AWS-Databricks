# Databricks notebook source
# Phase 1 stub: Delta maintenance (OPTIMIZE / VACUUM).
# Implemented in Phase 6 (Monitoring).
# Thin entrypoint only.

# dbutils is provided by the Databricks runtime; made explicit so local
# lint (ruff) does not flag an undefined name.
dbutils = globals().get("dbutils")

# COMMAND ----------

# Widgets: env (dev)
dbutils.widgets.text("env", "dev")

# COMMAND ----------

# TODO (Phase 6): approved OPTIMIZE / VACUUM on Delta tables only.
raise NotImplementedError("maintenance is implemented in Phase 6")
