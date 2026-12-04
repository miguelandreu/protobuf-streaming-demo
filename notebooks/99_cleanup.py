# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Cleanup
# MAGIC **First pause or delete the continuous ingestion job** (otherwise it keeps a cluster running and fails when its tables disappear).
# MAGIC Then set `confirm = DROP` to delete the whole demo schema, including the volume with the descriptors and checkpoints.

# COMMAND ----------

dbutils.widgets.text("catalog", "playground", "Catalog")
dbutils.widgets.text("schema", "protobuf_demo", "Schema")
dbutils.widgets.dropdown("confirm", "no", ["no", "DROP"], "Type DROP to confirm")

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------

for q in spark.streams.active:  # streams started in THIS notebook's session (none, normally)
    q.stop()

if dbutils.widgets.get("confirm") == "DROP":
    spark.sql(f"DROP SCHEMA IF EXISTS {FQ} CASCADE")
    print(f"dropped {FQ}")
else:
    print(f"nothing dropped. Set confirm = DROP to remove {FQ} (and its volume).")