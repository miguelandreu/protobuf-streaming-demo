# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates everything the demo needs, then runs a self-test of the whole decode chain.
# MAGIC
# MAGIC **Creates** (in `<catalog>.<schema>`):
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | volume `demo_files` | descriptor files (`.desc`) and streaming checkpoints |
# MAGIC | `raw_events_topic` | stand-in for the Kafka/MSK topic (the producer writes protobuf bytes here) |
# MAGIC | `bronze_order_events` | raw bytes + transport metadata. **Never decoded**, so it can always be replayed |
# MAGIC | `silver_order_events` | decoded, validated rows. Created with the **v1** columns only; v2 columns arrive through schema evolution |
# MAGIC | `quarantine_order_events` | dead-letter table: raw bytes + the reason they failed |
# MAGIC | `ingest_metrics` | one row per micro-batch (rows in/ok/quarantined, stale-schema rows, lag) |
# MAGIC | `decoder_config` | one row: active descriptor version + parse mode, read on every batch |
# MAGIC | `v_pipeline_health` | view that turns the metrics into `OK` / `ALERT_*` |
# MAGIC
# MAGIC **Permissions needed:** `CREATE SCHEMA` on the catalog (or an existing schema where you can `CREATE TABLE` and `CREATE VOLUME`).
# MAGIC
# MAGIC Set `reset = yes` to drop everything and start over. **Stop the ingestion job/stream first.**

# COMMAND ----------

dbutils.widgets.text("catalog", "playground", "Catalog")
dbutils.widgets.text("schema", "protobuf_demo", "Schema")
dbutils.widgets.dropdown("reset", "no", ["no", "yes"], "Reset (drop all demo objects)")

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------

RESET = dbutils.widgets.get("reset") == "yes"

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Schema, volume, folders

# COMMAND ----------

if RESET:
    print("RESET: dropping demo tables and checkpoints")
    for t in [T_RAW, T_BRONZE, T_SILVER, T_QUAR, T_METRICS, T_CONFIG]:
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"DROP VIEW IF EXISTS {V_HEALTH}")
    try:
        dbutils.fs.rm(CKPT_DIR, True)
    except Exception as e:
        print("checkpoint cleanup:", e)
    
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.{VOLUME_NAME}")
for d in [DESC_DIR, CKPT_DIR]:
    dbutils.fs.mkdirs(d)
print("ok:", FQ, VOLUME_PATH)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Descriptor files
# MAGIC `from_protobuf` needs a **descriptor set**. Normally you produce it from the `.proto` with
# MAGIC `protoc --include_imports --descriptor_set_out=...` (see `scripts/build_descriptors.sh` and the `proto/` folder in the bundle).
# MAGIC So the demo has no extra dependency, the three descriptors are **built here in code** with the `protobuf` Python package
# MAGIC (the same structure `protoc` produces for `order_event_v1.proto`, `order_event_v2.proto` and `order_event_v3_breaking.proto`).
# MAGIC
# MAGIC * **v1:** `OrderEvent` with fields 1-6.
# MAGIC * **v2:** adds fields 7-9 and the nested `Merchant` message (compatible evolution).
# MAGIC * **v3_breaking:** field 3 changes from `int64 amount_minor` to `string amount_text` (a breaking change, on purpose).

# COMMAND ----------

from google.protobuf import descriptor_pb2 as dp

_T = dp.FieldDescriptorProto


def build_descriptor_set(version: str) -> bytes:
    """Serialized FileDescriptorSet for the demo schema ('v1', 'v2' or 'v3_breaking'). No package, so messageName = 'OrderEvent'."""
    fds = dp.FileDescriptorSet()
    fd = fds.file.add()
    fd.name = f"order_event_{version}.proto"
    fd.syntax = "proto3"

    enum = fd.enum_type.add()
    enum.name = "EventType"
    for i, n in enumerate(["EVENT_TYPE_UNSPECIFIED", "ORDER_CREATED", "ORDER_AUTHORIZED", "ORDER_CAPTURED", "ORDER_REFUNDED"]):
        v = enum.value.add()
        v.name, v.number = n, i

    def add_fields(msg, fields):
        for name, number, ftype, type_name in fields:
            f = msg.field.add()
            f.name, f.number, f.type, f.label = name, number, ftype, _T.LABEL_OPTIONAL
            if type_name:
                f.type_name = type_name

    if version in ("v2", "v3_breaking"):
        merchant = fd.message_type.add()
        merchant.name = "Merchant"
        add_fields(merchant, [("merchant_id", 1, _T.TYPE_STRING, None), ("country", 2, _T.TYPE_STRING, None)])

    amount = ("amount_text", 3, _T.TYPE_STRING, None) if version == "v3_breaking" else ("amount_minor", 3, _T.TYPE_INT64, None)
    fields = [
        ("order_id", 1, _T.TYPE_STRING, None),
        ("customer_id", 2, _T.TYPE_STRING, None),
        amount,
        ("currency", 4, _T.TYPE_STRING, None),
        ("event_type", 5, _T.TYPE_ENUM, ".EventType"),
        ("event_ts_ms", 6, _T.TYPE_INT64, None),
    ]
    if version in ("v2", "v3_breaking"):
        fields += [
            ("payment_method", 7, _T.TYPE_STRING, None),
            ("risk_score", 8, _T.TYPE_DOUBLE, None),
            ("merchant", 9, _T.TYPE_MESSAGE, ".Merchant"),
        ]
    order = fd.message_type.add()
    order.name = "OrderEvent"
    add_fields(order, fields)
    return fds.SerializeToString()


for version, meta in VERSIONS.items():
    with open(f"{DESC_DIR}/{meta['file']}", "wb") as f:
        f.write(build_descriptor_set(version))

display(dbutils.fs.ls(DESC_DIR))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Tables
# MAGIC Notes on the design:
# MAGIC * Column names `kafka_partition` / `kafka_offset` avoid the SQL reserved words `partition` / `offset`.
# MAGIC * `(kafka_topic, kafka_partition, kafka_offset)` is the natural key of a record. Silver and quarantine are MERGEd on it, so reprocessing is idempotent.
# MAGIC * `silver_order_events` is created with the **v1** columns only. When the decoder moves to v2, the pipeline adds `payment_method`, `risk_score`, `merchant_merchant_id`, `merchant_country` with `ALTER TABLE ... ADD COLUMNS`.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_RAW} (
  kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP,
  key BINARY, value BINARY, schema_version INT, producer_tag STRING)
COMMENT 'Stand-in for the Kafka/MSK topic. In production this table does not exist: the stream reads Kafka directly.'""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_BRONZE} (
  kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP,
  key BINARY, value BINARY, schema_version INT, ingest_ts TIMESTAMP)
COMMENT 'Raw protobuf bytes + transport metadata. Never decoded here, so any decoding bug is a replay, not a data loss.'
TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true)""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_SILVER} (
  kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP, schema_version INT,
  order_id STRING, customer_id STRING, amount_minor BIGINT, currency STRING, event_type STRING,
  event_ts_ms BIGINT, event_ts TIMESTAMP, decoder_version STRING, decoded_ts TIMESTAMP)
COMMENT 'Decoded + validated order events (v1 columns; newer columns are added by schema evolution).'
TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true)""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_QUAR} (
  kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP, schema_version INT,
  value BINARY, reason STRING, decoder_version STRING, parse_mode STRING,
  quarantined_ts TIMESTAMP, resolved_ts TIMESTAMP)
COMMENT 'Dead-letter table: raw bytes of records that could not be decoded or failed validation. resolved_ts is set when a replay succeeds.'""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_METRICS} (
  batch_id STRING, processed_ts TIMESTAMP, decoder_version STRING, parse_mode STRING,
  rows_in BIGINT, rows_ok BIGINT, rows_quarantined BIGINT, rows_stale_schema BIGINT,
  max_schema_version INT, max_lag_seconds DOUBLE)
COMMENT 'One row per processed micro-batch (also written by replays).'""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_CONFIG} (
  id INT, active_version STRING, parse_mode STRING, updated_ts TIMESTAMP)
COMMENT 'Single row. The stream reads it on every micro-batch to pick the descriptor and parse mode.'""")

spark.sql(f"""
INSERT INTO {T_CONFIG}
SELECT 1, 'v1', 'PERMISSIVE', current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM {T_CONFIG} WHERE id = 1)""")

spark.sql(f"""
CREATE OR REPLACE VIEW {V_HEALTH} AS
SELECT
  decoder_version,
  parse_mode,
  sum(rows_in)              AS rows_in,
  sum(rows_ok)              AS rows_ok,
  sum(rows_quarantined)     AS rows_quarantined,
  sum(rows_stale_schema)    AS rows_stale_schema,
  round(sum(rows_quarantined) / nullif(sum(rows_in), 0), 3) AS quarantine_ratio,
  max(max_schema_version)   AS newest_schema_version_seen,
  max(max_lag_seconds)      AS max_lag_seconds,
  CASE
    WHEN sum(rows_stale_schema) > 0 THEN 'ALERT_STALE_DESCRIPTOR'
    WHEN sum(rows_quarantined) / nullif(sum(rows_in), 0) > 0.05 THEN 'ALERT_DESER_FAILURES'
    ELSE 'OK'
  END AS status
FROM {T_METRICS}
WHERE processed_ts > current_timestamp() - INTERVAL 15 MINUTES
GROUP BY decoder_version, parse_mode""")

display(spark.sql(f"SHOW TABLES IN {FQ}"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Self-test of the decode chain
# MAGIC Encodes one event with the wire encoder and decodes it with `from_protobuf` + the **v1** descriptor, then feeds it a corrupt payload.
# MAGIC If this cell fails, fix it **before** starting the stream. Typical causes: descriptor path not readable, runtime older than DBR 12.2 LTS, compute without Unity Catalog volume access.

# COMMAND ----------

ev = make_event()
good = encode_order(ev, "v1")
bad = corrupt(good, "truncated")
p = f"{DESC_DIR}/{VERSIONS['v1']['file']}"

df = spark.createDataFrame([(1, bytearray(good)), (2, bytearray(bad))], "id int, value binary")
out = df.select("id", from_protobuf("value", MESSAGE_NAME, descFilePath=p, options={"mode": "PERMISSIVE"}).alias("evt"))
display(out)

rows = {r["id"]: r["evt"] for r in out.collect()}
assert rows[1] is not None and rows[1]["order_id"] == ev["order_id"], "good payload did not decode"
assert rows[1]["amount_minor"] == ev["amount_minor"], "amount mismatch"
bad_ok = rows[2] is None or rows[2]["order_id"] is None
print("good payload decoded:", rows[1]["order_id"])
print("corrupt payload ->", "null (as expected in PERMISSIVE mode)" if bad_ok else f"UNEXPECTED decode: {rows[2]}")
assert bad_ok, "corrupt payload should not decode to a valid order_id"
print("SELF-TEST PASSED")