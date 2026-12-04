# Databricks notebook source
# MAGIC %md
# MAGIC # `_common`: shared config and helpers
# MAGIC Pulled in by the other notebooks with `%run ./_common`. Do not run it on its own.
# MAGIC
# MAGIC It holds: names of schema/tables/volume, the dependency-free protobuf wire encoder used by the producer,
# MAGIC the decoder configuration helpers, and `process_batch`, the single function that decodes, validates and routes records
# MAGIC (used both by the live stream and by the replay/repair helpers).

# COMMAND ----------

dbutils.widgets.text("catalog", "playground", "Catalog")
dbutils.widgets.text("schema", "protobuf_demo", "Schema")

import json, random, struct, time, uuid, zlib
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T
from pyspark.sql.protobuf.functions import from_protobuf

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
FQ = f"{CATALOG}.{SCHEMA}"

VOLUME_NAME = "demo_files"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME_NAME}"
DESC_DIR = f"{VOLUME_PATH}/descriptors"
CKPT_DIR = f"{VOLUME_PATH}/checkpoints"

# Tables
T_RAW = f"{FQ}.raw_events_topic"        # stand-in for the Kafka/MSK topic
T_BRONZE = f"{FQ}.bronze_order_events"  # raw bytes + transport metadata, never decoded
T_SILVER = f"{FQ}.silver_order_events"  # decoded, validated
T_QUAR = f"{FQ}.quarantine_order_events"  # dead-letter: raw bytes + reason
T_METRICS = f"{FQ}.ingest_metrics"      # one row per processed micro-batch
T_CONFIG = f"{FQ}.decoder_config"       # which descriptor + parse mode is active (read on every batch)
V_HEALTH = f"{FQ}.v_pipeline_health"

MESSAGE_NAME = "OrderEvent"  # no proto package on purpose (see the .proto files)
TOPIC = "orders.events"
PARTITIONS = 3

# descriptor registry: file name + the schema_version number it corresponds to
VERSIONS = {
    "v1": {"file": "order_event_v1.desc", "num": 1},
    "v2": {"file": "order_event_v2.desc", "num": 2},
    "v3_breaking": {"file": "order_event_v3_breaking.desc", "num": 3},
}

KEYS = ["kafka_topic", "kafka_partition", "kafka_offset"]
META = KEYS + ["kafka_ts", "schema_version"]

try:
    # lets MERGE add new columns when a newer descriptor produces new fields
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
except Exception as e:  # some compute types restrict spark confs
    print(f"WARN: could not set autoMerge conf ({e}). Set it in the cluster config if schema evolution fails.")

print(f"Using {FQ}  |  volume {VOLUME_PATH}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Protobuf wire encoder (producer side)
# MAGIC A tiny, dependency-free encoder for the demo messages, so the producer runs anywhere.
# MAGIC Real producers use generated classes from `protoc`; the bytes are the same.
# MAGIC Like real proto3 serializers it omits zero/empty values.

# COMMAND ----------

EVENT_TYPES = {"ORDER_CREATED": 1, "ORDER_AUTHORIZED": 2, "ORDER_CAPTURED": 3, "ORDER_REFUNDED": 4}


def _varint(n: int) -> bytes:
    if n < 0:
        n += 1 << 64
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _key(field: int, wire_type: int) -> bytes:
    return _varint((field << 3) | wire_type)


def _f_varint(field, n):
    return _key(field, 0) + _varint(n) if n else b""


def _f_bytes(field, b):
    return _key(field, 2) + _varint(len(b)) + b if b else b""


def _f_string(field, s):
    return _f_bytes(field, s.encode("utf-8")) if s else b""


def _f_double(field, x):
    return _key(field, 1) + struct.pack("<d", x) if x else b""


def encode_order(ev: dict, version: str) -> bytes:
    """Encode one event as schema 'v1' or 'v2' (field numbers match the .proto files)."""
    out = (
        _f_string(1, ev["order_id"])
        + _f_string(2, ev["customer_id"])
        + _f_varint(3, ev["amount_minor"])
        + _f_string(4, ev["currency"])
        + _f_varint(5, EVENT_TYPES[ev["event_type"]])
        + _f_varint(6, ev["event_ts_ms"])
    )
    if version == "v2":
        m = ev["merchant"]
        merchant = _f_string(1, m["merchant_id"]) + _f_string(2, m["country"])
        out += _f_string(7, ev["payment_method"]) + _f_double(8, ev["risk_score"]) + _f_bytes(9, merchant)
    elif version != "v1":
        raise ValueError(f"unknown producer version {version}")
    return out


_METHODS = ["KLARNA_PAY_LATER", "PAY_IN_3", "CARD", "BANK_TRANSFER"]
_CURRENCIES = ["SEK", "EUR", "GBP", "NOK", "DKK"]
_COUNTRIES = ["SE", "DE", "GB", "NO", "DK"]


def make_event() -> dict:
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"cust_{random.randint(1, 500):04d}",
        "amount_minor": random.randint(500, 250_000),  # never 0: proto3 omits zero values
        "currency": random.choice(_CURRENCIES),
        "event_type": random.choices(list(EVENT_TYPES), weights=[40, 30, 25, 5])[0],
        "event_ts_ms": int(time.time() * 1000),
        "payment_method": random.choice(_METHODS),
        "risk_score": round(random.uniform(0.01, 0.99), 3),
        "merchant": {"merchant_id": f"m_{random.randint(1, 80):03d}", "country": random.choice(_COUNTRIES)},
    }


def corrupt(payload: bytes, kind: str) -> bytes:
    """Produce payloads that real protobuf parsers reject (or that decode to nothing)."""
    if kind == "truncated":  # cut inside the first length-delimited field (order_id)
        return payload[: 2 + max(1, (payload[1] // 2))]
    if kind == "garbage":  # an unterminated varint tag
        return b"\xff" * 12
    if kind == "text":  # someone published JSON/plain text on the topic
        return b'{"order_id": "not protobuf"}'
    if kind == "empty":  # valid protobuf (empty message) but useless: every field null
        return b""
    raise ValueError(kind)


CORRUPT_KINDS = ["truncated", "garbage", "text", "empty"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## Decoder configuration (which descriptor is active)
# MAGIC The stream reads this one-row table at the start of **every micro-batch**. Changing the active descriptor
# MAGIC therefore takes effect on the next batch, with no redeploy and no restart, and the checkpoint stays valid.

# COMMAND ----------


def get_decoder_config():
    r = spark.table(T_CONFIG).where("id = 1").first()
    return r["active_version"], r["parse_mode"]


def set_decoder_config(version=None, mode=None):
    if version is not None and version not in VERSIONS:
        raise ValueError(f"version must be one of {list(VERSIONS)}")
    if mode is not None and mode not in ("PERMISSIVE", "FAILFAST"):
        raise ValueError("mode must be PERMISSIVE or FAILFAST")
    sets = ["updated_ts = current_timestamp()"]
    if version:
        sets.append(f"active_version = '{version}'")
    if mode:
        sets.append(f"parse_mode = '{mode}'")
    spark.sql(f"UPDATE {T_CONFIG} SET {', '.join(sets)} WHERE id = 1")
    print("decoder config is now:", get_decoder_config())


# COMMAND ----------
# MAGIC %md
# MAGIC ## `process_batch`: decode, validate, route
# MAGIC For each micro-batch of raw records:
# MAGIC 1. decode `value` with the active descriptor (`from_protobuf`, mode from config);
# MAGIC 2. classify: a record is **good** if `order_id` and `amount_minor` decoded, otherwise it gets a **reason**;
# MAGIC 3. MERGE good rows into silver (adds new columns automatically) and bad rows into quarantine, keyed on topic/partition/offset, so replays are idempotent;
# MAGIC 4. write one metrics row, including how many records were written with a *newer* schema than the active descriptor knows (`rows_stale_schema`).

# COMMAND ----------


def _upsert(df, table):
    cond = " AND ".join(f"t.{k} = s.{k}" for k in KEYS)
    (DeltaTable.forName(spark, table).alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def process_batch(batch_df, batch_id):
    version, mode = get_decoder_config()
    desc_path = f"{DESC_DIR}/{VERSIONS[version]['file']}"
    decoder_num = VERSIONS[version]["num"]

    decoded = (batch_df.select(*META, "value")
               .withColumn("evt", from_protobuf(F.col("value"), MESSAGE_NAME,
                                                descFilePath=desc_path, options={"mode": mode})))
    fields = {f.name: f.dataType for f in decoded.schema["evt"].dataType.fields}
    evt = F.col("evt")

    order_id = evt["order_id"] if "order_id" in fields else F.lit(None).cast("string")
    amount = evt["amount_minor"] if "amount_minor" in fields else F.lit(None).cast("long")
    reason = (F.when(F.col("value").isNull(), F.lit("NULL_PAYLOAD"))
               .when(order_id.isNull(), F.lit("DESER_FAILED_OR_EMPTY"))
               .when(amount.isNull(), F.lit("REQUIRED_FIELD_MISSING:amount_minor")))
    classified = decoded.withColumn("_reason", reason).persist()
    try:
        # with parse mode FAILFAST a corrupt record raises right here, inside the first action
        a = classified.agg(
            F.count(F.lit(1)).alias("n"),
            F.sum(F.when(F.col("_reason").isNull(), 1).otherwise(0)).alias("ok"),
            F.sum(F.when(F.col("_reason").isNotNull(), 1).otherwise(0)).alias("bad"),
            F.sum(F.when(F.col("schema_version") > decoder_num, 1).otherwise(0)).alias("stale"),
            F.max("schema_version").alias("max_sv"),
            F.max(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_ts")).alias("lag"),
        ).first()
        n, ok_n, bad_n, stale_n = (a["n"] or 0), (a["ok"] or 0), (a["bad"] or 0), (a["stale"] or 0)

        if bad_n > 0:
            bad_df = classified.where("_reason IS NOT NULL").select(
                *META, "value",
                F.col("_reason").alias("reason"),
                F.lit(version).alias("decoder_version"),
                F.lit(mode).alias("parse_mode"),
                F.current_timestamp().alias("quarantined_ts"),
                F.lit(None).cast("timestamp").alias("resolved_ts"))
            _upsert(bad_df, T_QUAR)

        if ok_n > 0:
            cols = []
            for name, dt in fields.items():  # flatten one level of nested messages: merchant -> merchant_*
                if isinstance(dt, T.StructType):
                    cols += [F.col(f"evt.{name}.{s.name}").alias(f"{name}_{s.name}") for s in dt.fields]
                else:
                    cols.append(evt[name].alias(name))
            ok_df = classified.where("_reason IS NULL").select(*META, *cols)
            if "event_ts_ms" in fields:
                ok_df = ok_df.withColumn("event_ts", (F.col("event_ts_ms") / 1000).cast("timestamp"))
            ok_df = (ok_df.withColumn("decoder_version", F.lit(version))
                          .withColumn("decoded_ts", F.current_timestamp()))
            _upsert(ok_df, T_SILVER)

        metrics = spark.createDataFrame(
            [(str(batch_id), datetime.now(timezone.utc), version, mode, int(n), int(ok_n), int(bad_n),
              int(stale_n), int(a["max_sv"]) if a["max_sv"] is not None else None,
              float(a["lag"]) if a["lag"] is not None else None)],
            "batch_id string, processed_ts timestamp, decoder_version string, parse_mode string, rows_in long, "
            "rows_ok long, rows_quarantined long, rows_stale_schema long, max_schema_version int, max_lag_seconds double")
        metrics.write.mode("append").saveAsTable(T_METRICS)
    finally:
        classified.unpersist()


# COMMAND ----------
# MAGIC %md
# MAGIC ## Repair helpers (replay from bronze / quarantine)
# MAGIC Because bronze and quarantine keep the **raw bytes**, any decoding mistake can be repaired by replaying them
# MAGIC through the (fixed) decoder. Silver and quarantine are MERGEd on topic/partition/offset, so replays never duplicate.

# COMMAND ----------


def reprocess_stale():
    """Re-decode bronze rows that silver holds from an OLDER descriptor than the row's schema_version."""
    case = " ".join(f"WHEN '{v}' THEN {m['num']}" for v, m in VERSIONS.items())
    on = " AND ".join(f"b.{k} = s.{k}" for k in KEYS)
    stale = spark.sql(f"""
        SELECT b.kafka_topic, b.kafka_partition, b.kafka_offset, b.kafka_ts, b.schema_version, b.value
        FROM {T_BRONZE} b JOIN {T_SILVER} s ON {on}
        WHERE b.schema_version > CASE s.decoder_version {case} ELSE 0 END""")
    n = stale.count()
    if n:
        process_batch(stale, f"reprocess_stale_{int(time.time())}")
    print(f"reprocessed {n} stale rows with decoder {get_decoder_config()}")
    return n


def replay_quarantine(reason_like="%", decoder_version=None):
    """Send unresolved quarantined records back through the active decoder; mark the ones that now succeed.

    decoder_version: only replay records that were quarantined while that descriptor was active
    (e.g. "v3_breaking" after a bad rollout). Without it, genuinely corrupt records are retried too
    and fail again, which is wasted work."""
    q = (spark.table(T_QUAR).where("resolved_ts IS NULL")
         .where(F.col("reason").like(reason_like)))
    if decoder_version is not None:
        q = q.where(F.col("decoder_version") == decoder_version)
    q = q.select(*META, "value")
    n = q.count()
    if n:
        process_batch(q, f"replay_quarantine_{int(time.time())}")
    on = " AND ".join(f"q.{k} = s.{k}" for k in KEYS)
    spark.sql(f"""MERGE INTO {T_QUAR} q USING {T_SILVER} s ON {on}
                  WHEN MATCHED AND q.resolved_ts IS NULL THEN UPDATE SET resolved_ts = current_timestamp()""")
    left = spark.table(T_QUAR).where("resolved_ts IS NULL").count()
    print(f"replayed {n} quarantined records; {left} still unresolved")


def pending_count():
    """Raw records that are in neither silver nor quarantine yet (i.e. the end-to-end lag in records)."""
    on_s = " AND ".join(f"r.{k} = s.{k}" for k in KEYS)
    on_q = " AND ".join(f"r.{k} = q.{k}" for k in KEYS)
    return spark.sql(f"""SELECT count(*) c FROM {T_RAW} r
                         LEFT ANTI JOIN {T_SILVER} s ON {on_s}
                         LEFT ANTI JOIN {T_QUAR} q ON {on_q}""").first()["c"]


def wait_until_caught_up(timeout_s=180, poll_s=5):
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        p = pending_count()
        if p == 0:
            print(f"caught up after {int(time.time() - t0)}s")
            return True
        print(f"  pending records: {p}")
        time.sleep(poll_s)
    print("timeout: is the ingestion stream (notebook 02 / the job) running?")
    return False


def peek(version, n=5):
    """Decode the latest bronze rows with ANY descriptor, without writing: shows what a given descriptor can see."""
    p = f"{DESC_DIR}/{VERSIONS[version]['file']}"
    return (spark.table(T_BRONZE).orderBy(F.col("ingest_ts").desc()).limit(n)
            .select("kafka_partition", "kafka_offset", "schema_version",
                    from_protobuf(F.col("value"), MESSAGE_NAME, descFilePath=p,
                                  options={"mode": "PERMISSIVE"}).alias(f"decoded_with_{version}")))
