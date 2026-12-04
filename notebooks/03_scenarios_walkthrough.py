# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Scenario walkthrough
# MAGIC Run this notebook **while the ingestion stream is running** (the job from `job/ingestion_job.yaml`, or notebook `02` in another tab).
# MAGIC Run the cells top to bottom; each scenario says what to expect.
# MAGIC Any compute works for this notebook, including serverless.
# MAGIC
# MAGIC | # | Scenario | The point |
# MAGIC |---|---|---|
# MAGIC | 0 | Baseline | the happy path works end to end |
# MAGIC | 1 | **Schema evolution, quiet failure** | producer ships v2, consumer still on v1: **no error, new fields silently dropped**. Only a metric reveals it |
# MAGIC | 2 | **Schema evolution, fixed** | roll the decoder to v2 with no restart: Delta adds the columns; replay old rows to back-fill them |
# MAGIC | 3 | **De-serialization failures** | corrupt bytes are quarantined; the stream never stops |
# MAGIC | 4 | **Wrong descriptor deployed** | a breaking schema nulls a required field for everything; alert, roll back, replay from quarantine |
# MAGIC | 5 | (optional) **`FAILFAST` poison pill** | why we do not use the default parse mode |
# MAGIC
# MAGIC Expected numbers below assume you start from a clean state (`00_setup` with `reset = yes`) and use the default producer sizes (150 records per run).
# MAGIC
# MAGIC ### Alerts: when to run them by hand
# MAGIC The three SQL alerts deployed by the bundle (`resources/alerts.yml`) are evaluated every 5 minutes. During the demo you do not have to wait: in *Alerts*, open the alert and use **Test condition** right after the cell that should change it.
# MAGIC It makes sense to run an alert by hand (1) before a scenario, to show the baseline is clean; (2) right after a scenario, to show the alert firing; (3) right after a fix, to show how the alert reacts. Each scenario below says which alert to check.
# MAGIC Two things can make a manual run misleading:
# MAGIC * `v_pipeline_health` looks back 15 minutes, so `stale descriptor` and `quarantine ratio` stay triggered after a fix until the old batches leave that window.
# MAGIC * `pipeline stalled` only counts records older than 5 minutes, so it cannot fire right after the cell that causes the stall.

# COMMAND ----------

dbutils.widgets.text("catalog", "playground", "Catalog")
dbutils.widgets.text("schema", "protobuf_demo", "Schema")

# COMMAND ----------
# MAGIC %run ./_common

# COMMAND ----------

def run_producer(scenario, ticks=15, events_per_tick=10, tick_seconds=2, bad_ratio=0.25):
    res = dbutils.notebook.run("./01_producer", 900, {
        "catalog": CATALOG, "schema": SCHEMA, "scenario": scenario, "ticks": str(ticks),
        "events_per_tick": str(events_per_tick), "tick_seconds": str(tick_seconds), "bad_ratio": str(bad_ratio)})
    print("producer:", res)
    return json.loads(res)


def state():
    print("decoder config:", get_decoder_config())
    display(spark.sql(f"""
      SELECT (SELECT count(*) FROM {T_RAW}) AS raw_topic,
             (SELECT count(*) FROM {T_BRONZE}) AS bronze,
             (SELECT count(*) FROM {T_SILVER}) AS silver,
             (SELECT count(*) FROM {T_QUAR} WHERE resolved_ts IS NULL) AS quarantine_open,
             (SELECT count(*) FROM {T_QUAR} WHERE resolved_ts IS NOT NULL) AS quarantine_resolved"""))
    display(spark.table(V_HEALTH))


# COMMAND ----------
# MAGIC %md
# MAGIC ## Scenario 0 · Baseline (decoder v1, producer v1)
# MAGIC **Expect:** silver = 150, quarantine = 0, health = `OK`.
# MAGIC **Alert check (optional):** run the three alerts by hand now. All should be `OK`: this is the baseline to compare with.

# COMMAND ----------
# Ensure that decoder config starts as v1 permissive
set_decoder_config(version='v1', mode='PERMISSIVE')

# COMMAND ----------

print("decoder:", get_decoder_config())
assert get_decoder_config() == ("v1", "PERMISSIVE"), "run: set_decoder_config(version='v1', mode='PERMISSIVE')"
run_producer("v1_normal")
wait_until_caught_up()
state()
display(spark.table(T_SILVER).orderBy(F.col("kafka_ts").desc()).limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Scenario 1 · Schema evolution: the producer upgrades first (quiet failure)
# MAGIC The producer team ships **v2** (3 new fields). A compatible change, so nothing breaks, **and nothing tells you the consumer is now blind to them**.
# MAGIC
# MAGIC **Expect:**
# MAGIC * silver grows to 300 rows, no errors, no quarantine;
# MAGIC * silver still has **no** `payment_method` / `risk_score` / `merchant_*` columns;
# MAGIC * `v_pipeline_health` turns **`ALERT_STALE_DESCRIPTOR`** (`rows_stale_schema` = 150), because records carry `schema_version = 2` but the active descriptor is v1;
# MAGIC * the new data is *not lost*: it is in bronze as bytes, and `peek('v2')` shows what a v2 descriptor would see.
# MAGIC
# MAGIC **Alert check:** run `stale descriptor` by hand. It should trigger (`stale_rows` = 150). This is the moment to show it: nothing else in the pipeline reports the problem. `quarantine ratio` and `pipeline stalled` stay `OK`.

# COMMAND ----------

run_producer("v2_new_fields")
wait_until_caught_up()
state()
print("silver columns:", spark.table(T_SILVER).columns)

# COMMAND ----------

# What the v1 descriptor sees vs what is really in the bytes
display(peek("v1", 3))
display(peek("v2", 3))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Scenario 2 · Schema evolution: roll the decoder to v2, then back-fill
# MAGIC `set_decoder_config` only updates one row. The stream reads it on the next micro-batch, so there is **no redeploy and no restart**.
# MAGIC
# MAGIC **Expect:**
# MAGIC * new records (100) decode with v2, and silver gains 4 columns by schema evolution (`payment_method`, `risk_score`, `merchant_merchant_id`, `merchant_country`);
# MAGIC * rows written earlier have `NULL` in the new columns;
# MAGIC * `reprocess_stale()` re-decodes the 150 v2 rows that were decoded with v1 and back-fills them (MERGE on topic/partition/offset: no duplicates);
# MAGIC * health goes back to `OK` for the new batches (the 15-minute window still shows the old stale rows under decoder `v1`, which is correct history).
# MAGIC
# MAGIC **Alert check:** run `stale descriptor` again after `reprocess_stale()`. Expect it to be **still triggered**: the 15-minute window still holds the old stale batches. It returns to `OK` about 15 minutes after the last stale batch, not right after the fix. Use `state()` for the real status in the meantime.

# COMMAND ----------

set_decoder_config(version="v2")
run_producer("v2_new_fields", ticks=10)
wait_until_caught_up()
print("silver columns:", spark.table(T_SILVER).columns)
display(spark.sql(f"""SELECT decoder_version, schema_version, count(*) n, count(payment_method) with_payment_method
                      FROM {T_SILVER} GROUP BY 1, 2 ORDER BY 1, 2"""))

# COMMAND ----------

reprocess_stale()
display(spark.sql(f"""SELECT decoder_version, schema_version, count(*) n, count(payment_method) with_payment_method
                      FROM {T_SILVER} GROUP BY 1, 2 ORDER BY 1, 2"""))
state()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Scenario 3 · De-serialization failures
# MAGIC The producer now sends v2 messages where ~25% are corrupt: truncated, garbage bytes, plain text (JSON on the topic) and empty payloads.
# MAGIC
# MAGIC **Expect (random, roughly):** about 38 of 150 records land in quarantine, about 112 in silver; the stream keeps running; bronze holds **all 150** raw payloads.
# MAGIC Reasons are `DESER_FAILED_OR_EMPTY` (the decoder produced nothing usable). `producer_tag` in `raw_events_topic` tells you which kind of corruption each one was.
# MAGIC
# MAGIC Parse mode `PERMISSIVE` makes `from_protobuf` return NULL fields for a record it cannot parse instead of throwing, and `process_batch` routes those records to quarantine.
# MAGIC
# MAGIC **Alert check:** run `quarantine ratio` by hand. About 25% of the new records are quarantined, above the 5% threshold, so it should trigger. The ratio is computed over the last 15 minutes, so earlier clean batches dilute it; with the default sizes it stays well above 5%.

# COMMAND ----------

run_producer("corrupt_mix", bad_ratio=0.25)
wait_until_caught_up()
state()

# COMMAND ----------

display(spark.sql(f"SELECT reason, decoder_version, count(*) n FROM {T_QUAR} GROUP BY 1, 2 ORDER BY n DESC"))
# the raw evidence is preserved: look at the bytes, and join back to what the producer said it sent
display(spark.sql(f"""
  SELECT q.kafka_partition, q.kafka_offset, q.reason, hex(q.value) AS payload_hex, r.producer_tag
  FROM {T_QUAR} q JOIN {T_RAW} r
    ON q.kafka_topic = r.kafka_topic AND q.kafka_partition = r.kafka_partition AND q.kafka_offset = r.kafka_offset
  WHERE q.resolved_ts IS NULL ORDER BY q.quarantined_ts DESC LIMIT 20"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Scenario 4 · A wrong descriptor is deployed (breaking schema)
# MAGIC Someone activates `v3_breaking`, where field 3 changed from `int64 amount_minor` to `string amount_text`.
# MAGIC The bytes are fine, the schema is wrong. Spark's `from_protobuf` rejects a message when a field no longer has the wire type the descriptor says (`MALFORMED_PROTOBUF_MESSAGE` with `FAILFAST`).
# MAGIC With `PERMISSIVE` it does not raise: the whole record comes back as one NULL struct, not just the amount.
# MAGIC
# MAGIC **Expect:** every new record is quarantined with `DESER_FAILED_OR_EMPTY` and `decoder_version = v3_breaking`, `quarantine_ratio` ≈ 1.0, health = **`ALERT_DESER_FAILURES`**, silver stops growing.
# MAGIC It is the same reason the corrupt messages of scenario 3 got, so the replay filters by **decoder version**, not by reason.
# MAGIC Then roll back to v2 and `replay_quarantine(decoder_version="v3_breaking")`: the same records decode and flow into silver, and `resolved_ts` is set. Nothing was lost.
# MAGIC The truly corrupt records of scenario 3 stay in quarantine: no descriptor can decode them.
# MAGIC
# MAGIC **Alert check:** run `quarantine ratio` twice.
# MAGIC * Right after the wrong descriptor (first cell): the ratio for `v3_breaking` is about 1.0, so it triggers. This is the alert that tells you something is badly wrong.
# MAGIC * Right after the rollback and `replay_quarantine` (second cell): it will probably **still be triggered**, even though `state()` shows nothing new open in quarantine. The alert reads the 15-minute window of metrics, not the current quarantine table. That is the limit of a windowed alert: use `state()` to confirm the fix.

# COMMAND ----------

before = spark.table(T_SILVER).count()
set_decoder_config(version="v3_breaking")
run_producer("v2_new_fields", ticks=6)
wait_until_caught_up()
state()
print("silver rows before/after:", before, spark.table(T_SILVER).count())
display(spark.sql(f"SELECT reason, decoder_version, count(*) n FROM {T_QUAR} WHERE resolved_ts IS NULL GROUP BY 1, 2"))

# COMMAND ----------

# incident response: roll back the descriptor, then replay what was quarantined by the bad descriptor
set_decoder_config(version="v2")
replay_quarantine(decoder_version="v3_breaking")
state()
display(spark.sql(f"SELECT reason, resolved_ts IS NOT NULL AS resolved, count(*) n FROM {T_QUAR} GROUP BY 1, 2 ORDER BY 1, 2"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Scenario 5 (optional) · `FAILFAST`: the poison pill
# MAGIC With `FAILFAST` (Spark's default), the first corrupt record raises an exception **inside the micro-batch**. The query fails, the run fails and the continuous job restarts it,
# MAGIC and it **fails again on the same batch**, because the checkpoint says that batch is not done. The stream is stuck in a restart loop and silver stops.
# MAGIC
# MAGIC **Expect:** after the corrupt data arrives, the `silver_decode` query dies; the job run page shows failed runs repeating. Fix: `set_decoder_config(mode='PERMISSIVE')`.
# MAGIC The next automatic restart processes the batch (corrupt rows go to quarantine) and the backlog drains.
# MAGIC
# MAGIC Only run this with the ingestion running as a **continuous job**, otherwise you have to restart notebook `02` by hand.
# MAGIC
# MAGIC **Alert check:** run `pipeline stalled` by hand **at least 5 minutes** after the cell that sets `FAILFAST`, because it only counts records older than 5 minutes. It triggers while `silver_decode` keeps failing. After the fix (`PERMISSIVE`) and the job's next restart it returns to `OK` once `pending_count()` is 0.

# COMMAND ----------

set_decoder_config(mode="FAILFAST")
run_producer("corrupt_mix", ticks=3, bad_ratio=0.5)
print("Now watch the job: silver_decode should fail and keep failing. pending records:", pending_count())

# COMMAND ----------

# the fix (then wait for the job's next restart)
set_decoder_config(mode="PERMISSIVE")
wait_until_caught_up(timeout_s=600, poll_s=15)
state()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Useful monitoring queries (the same ones you would wire into a Databricks SQL alert)

# COMMAND ----------

display(spark.table(V_HEALTH))  # status per decoder version: OK / ALERT_STALE_DESCRIPTOR / ALERT_DESER_FAILURES

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {T_METRICS} ORDER BY processed_ts DESC LIMIT 20"))