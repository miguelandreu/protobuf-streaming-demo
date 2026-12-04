# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Producer (Kafka stand-in)
# MAGIC Appends Kafka-shaped protobuf records to `raw_events_topic`, one small commit per "tick", so the ingestion stream sees a steady flow.
# MAGIC Notebook `03` calls this one with `dbutils.notebook.run`; you can also run it by hand.
# MAGIC
# MAGIC | scenario | what it sends |
# MAGIC |---|---|
# MAGIC | `v1_normal` | schema v1 messages, `schema_version = 1` |
# MAGIC | `v2_new_fields` | schema v2 messages (payment_method, risk_score, merchant), `schema_version = 2` |
# MAGIC | `corrupt_mix` | v2 messages where `bad_ratio` of them are corrupt (truncated, garbage, text, empty); `producer_tag` records which kind |
# MAGIC
# MAGIC Default size: 15 ticks x 10 events = 150 records per run.
# MAGIC This notebook only writes to `raw_events_topic`. It never starts a stream.

# COMMAND ----------

dbutils.widgets.text("catalog", "playground", "Catalog")
dbutils.widgets.text("schema", "protobuf_demo", "Schema")
dbutils.widgets.dropdown("scenario", "v1_normal", ["v1_normal", "v2_new_fields", "corrupt_mix"], "Scenario")
dbutils.widgets.text("ticks", "15", "Ticks")
dbutils.widgets.text("events_per_tick", "10", "Events per tick")
dbutils.widgets.text("tick_seconds", "2", "Seconds between ticks")
dbutils.widgets.text("bad_ratio", "0.25", "Corrupt ratio (corrupt_mix only)")

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------

SCENARIO = dbutils.widgets.get("scenario")
TICKS = int(dbutils.widgets.get("ticks"))
EVENTS_PER_TICK = int(dbutils.widgets.get("events_per_tick"))
TICK_SECONDS = float(dbutils.widgets.get("tick_seconds"))
BAD_RATIO = float(dbutils.widgets.get("bad_ratio"))

# scenario -> (encoder version, schema_version header, corrupt allowed)
SCENARIOS = {
    "v1_normal": ("v1", 1, False),
    "v2_new_fields": ("v2", 2, False),
    "corrupt_mix": ("v2", 2, True),
}
if SCENARIO not in SCENARIOS:
    raise ValueError(f"unknown scenario {SCENARIO}; use one of {list(SCENARIOS)}")
ENC_VERSION, SCHEMA_VERSION, WITH_CORRUPTION = SCENARIOS[SCENARIO]

RAW_SCHEMA = ("kafka_topic string, kafka_partition int, kafka_offset bigint, kafka_ts timestamp, "
              "key binary, value binary, schema_version int, producer_tag string")

# COMMAND ----------

# Next offset per partition: continue after what is already on the "topic" (offsets must be unique per partition)
next_offset = {p: 0 for p in range(PARTITIONS)}
for r in (spark.table(T_RAW).where(F.col("kafka_topic") == TOPIC)
          .groupBy("kafka_partition").agg(F.max("kafka_offset").alias("m")).collect()):
    next_offset[r["kafka_partition"]] = int(r["m"]) + 1
print("starting offsets:", next_offset)


def build_record(now):
    ev = make_event()
    payload = encode_order(ev, ENC_VERSION)
    tag = "ok"
    if WITH_CORRUPTION and random.random() < BAD_RATIO:
        kind = random.choice(CORRUPT_KINDS)
        payload = corrupt(payload, kind)
        tag = f"corrupt:{kind}"
    part = zlib.crc32(ev["customer_id"].encode()) % PARTITIONS  # same customer -> same partition, like a keyed topic
    off = next_offset[part]
    next_offset[part] = off + 1
    return (TOPIC, part, off, now, ev["customer_id"].encode(), payload, SCHEMA_VERSION, tag)


# COMMAND ----------

sent, corrupt_n = 0, 0
for tick in range(TICKS):
    now = datetime.now(timezone.utc)
    rows = [build_record(now) for _ in range(EVENTS_PER_TICK)]
    corrupt_n += sum(1 for r in rows if r[7] != "ok")
    spark.createDataFrame(rows, RAW_SCHEMA).write.mode("append").saveAsTable(T_RAW)  # one Delta commit per tick
    sent += len(rows)
    print(f"tick {tick + 1}/{TICKS}: +{len(rows)} records (total {sent})")
    if tick < TICKS - 1:
        time.sleep(TICK_SECONDS)

result = {"scenario": SCENARIO, "schema_version": SCHEMA_VERSION, "records": sent,
          "corrupt": corrupt_n, "next_offsets": next_offset}
print(result)

# COMMAND ----------

dbutils.notebook.exit(json.dumps(result))