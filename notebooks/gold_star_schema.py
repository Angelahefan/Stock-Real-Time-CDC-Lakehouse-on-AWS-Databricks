# Databricks notebook source
# Silver CDF -> Gold fact / daily / dimensions (hourly incremental batch).
# Thin entrypoint only — shared logic lives in src/asx_index/.
# Each Gold consumer has its own CDF cursor in ops.watermarks and
# advances only after its own target write + gate pass (ADR-002).

# COMMAND ----------

import sys
from pathlib import Path

spark = globals().get("spark")
dbutils = globals().get("dbutils")

sys.path.insert(0, str(Path.cwd() / "src"))

# COMMAND ----------

# Widgets: env (dev), catalog, run_id (optional, for cursor audit).
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "asx_dev")
dbutils.widgets.text("run_id", "")

# COMMAND ----------

from asx_index.tables import (
    apply_gold_daily,
    apply_gold_fact,
    create_dim_date,
    create_dim_index,
    ensure_tables,
)

ENV = dbutils.widgets.get("env")
CATALOG = dbutils.widgets.get("catalog")
RUN_ID = dbutils.widgets.get("run_id") or None

ensure_tables(spark, CATALOG)
create_dim_index(spark, CATALOG)
create_dim_date(spark, CATALOG)

fact = apply_gold_fact(spark, CATALOG, run_id=RUN_ID)
print(f"gold_fact: {fact}")
daily = apply_gold_daily(spark, CATALOG, run_id=RUN_ID)
print(f"gold_daily: {daily}")
print(f"Gold star schema batch done (env={ENV})")
