# Databricks notebook source
# Silver -> Gold MA5/MA20.
#
# MA is a CDF incremental BATCH (hourly) in Phase 3, NOT a continuous
# streaming job. This file is named gold_streaming_aggregates.py for
# continuity with the ShopStream reference only — do not run it as a
# continuous stream. It uses the ONE shared recomputation function
# (asx_index.tables.recompute_ma_after_change, ADR-004) for normal
# updates and backfill, with its own independent gold_ma CDF cursor.
# Thin entrypoint only — shared logic lives in src/asx_index/.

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

# Widgets: env (dev), catalog, run_id (optional, for cursor audit).
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "asx_dev")
dbutils.widgets.text("run_id", "")

# COMMAND ----------

from asx_index.tables import apply_gold_ma, ensure_tables

ENV = dbutils.widgets.get("env")
CATALOG = dbutils.widgets.get("catalog")
RUN_ID = dbutils.widgets.get("run_id") or None

ensure_tables(spark, CATALOG)
result = apply_gold_ma(spark, CATALOG, run_id=RUN_ID)
print(f"gold_ma: {result}")
print(f"Gold MA batch done (env={ENV})")
