# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Ingestion stream (this is what the job runs)
# MAGIC Two Structured Streaming queries run side by side:
# MAGIC
# MAGIC ```
# MAGIC  topic (Kafka / raw_events_topic)
# MAGIC        │  query 1 "bronze_ingest": copy bytes + metadata, no decoding
# MAGIC        ▼
# MAGIC  bronze_order_events ──── query 2 "silver_decode": foreachBatch(process_batch)
# MAGIC                                   │  from_protobuf with the ACTIVE descriptor (decoder_config)
# MAGIC                          ┌────────┴─────────┐
# MAGIC                          ▼                  ▼
# MAGIC               silver_order_events   quarantine_order_events   (+ ingest_metrics per batch)
# MAGIC ```
# MAGIC
# MAGIC Design choices to point out to the customer:
# MAGIC * **Bronze keeps raw bytes.** A decoding bug never loses data; it becomes a replay.
# MAGIC * **Decoding happens in a second query**, so a poison message can stall silver but never the landing of data.
# MAGIC * **The descriptor is chosen per micro-batch** from `decoder_config`, so a schema rollout needs no redeploy or restart.
# MAGIC * **Parse mode `PERMISSIVE` + quarantine** instead of `FAILFAST`: one bad record must not stop the stream.
# MAGIC
# MAGIC **Compute:** use a classic job cluster (DBR 15.4 LTS or newer, single-user / Unity Catalog) with `processingTime`.
# MAGIC On serverless, time-based triggers may be unavailable depending on your workspace: use `trigger_mode = availableNow` inside a *continuous* job.
# MAGIC
# MAGIC **Kafka/MSK:** set `source_type = kafka`, fill `kafka_bootstrap_servers` and put auth options in `kafka_options_json` (see README).

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------

dbutils.widgets.dropdown("source_type", "delta_topic", ["delta_topic", "kafka"], "Source")
dbutils.widgets.dropdown("trigger_mode", "processingTime", ["processingTime", "availableNow"], "Trigger")
dbutils.widgets.text("trigger_seconds", "5", "Trigger interval (s)")
dbutils.widgets.text("kafka_bootstrap_servers", "", "Kafka bootstrap servers")
dbutils.widgets.text("kafka_options_json", "{}", "Extra Kafka options (JSON)")

SOURCE = dbutils.widgets.get("source_type")
TRIGGER_MODE = dbutils.widgets.get("trigger_mode")
TRIGGER_S = int(dbutils.widgets.get("trigger_seconds"))
trigger_kwargs = {"availableNow": True} if TRIGGER_MODE == "availableNow" else {"processingTime": f"{TRIGGER_S} seconds"}

# COMMAND ----------

def raw_stream():
    """Always returns: kafka_topic, kafka_partition, kafka_offset, kafka_ts, key, value, schema_version."""
    if SOURCE == "kafka":
        opts = json.loads(dbutils.widgets.get("kafka_options_json") or "{}")
        df = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", dbutils.widgets.get("kafka_bootstrap_servers"))
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")
              .option("includeHeaders", "true")
              .option("failOnDataLoss", "false")
              .options(**opts)
              .load())
        sv = F.expr("try_cast(cast(filter(headers, h -> h.key = 'schema_version')[0].value as string) as int)")
        return df.select(F.col("topic").alias("kafka_topic"), F.col("partition").alias("kafka_partition"),
                         F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_ts"),
                         "key", "value", sv.alias("schema_version"))
    return (spark.readStream.table(T_RAW)
            .select("kafka_topic", "kafka_partition", "kafka_offset", "kafka_ts", "key", "value", "schema_version"))


# COMMAND ----------
# MAGIC %md
# MAGIC ## Query 1: land raw bytes in bronze

# COMMAND ----------

bronze_q = (raw_stream()
            .withColumn("ingest_ts", F.current_timestamp())
            .writeStream
            .queryName("bronze_ingest")
            .option("checkpointLocation", f"{CKPT_DIR}/bronze")
            .trigger(**trigger_kwargs)
            .toTable(T_BRONZE))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Query 2: decode, validate, route (silver / quarantine / metrics)

# COMMAND ----------

silver_q = (spark.readStream.table(T_BRONZE)
            .writeStream
            .queryName("silver_decode")
            .foreachBatch(process_batch)
            .option("checkpointLocation", f"{CKPT_DIR}/silver")
            .trigger(**trigger_kwargs)
            .start())

print(f"started: source={SOURCE} trigger={trigger_kwargs} decoder={get_decoder_config()}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Keep running
# MAGIC In the job this cell blocks forever. If either query fails (for example the `FAILFAST` demo), the exception is raised, the run fails, and the
# MAGIC **continuous job restarts it automatically**, resuming from the checkpoints.

# COMMAND ----------

try:
    spark.streams.awaitAnyTermination()
except Exception:
    for q in spark.streams.active:
        q.stop()
    raise
