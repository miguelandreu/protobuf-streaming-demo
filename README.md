# Protobuf streaming on Databricks: runnable demo

A self-contained demo of real-time protobuf ingestion on Databricks, built to show three things to a customer:

1. a streaming pipeline that decodes protobuf (`from_protobuf`) into Delta tables, running as a **continuous job**;
2. what happens on **schema evolution**, including the quiet failure mode;
3. what happens on **de-serialization problems**, and how the design contains them.

> **Status:** the protobuf wire encoder, the corrupt-payload generators, the descriptors and the file formats were tested locally against the real protobuf parser (`scripts/test_wire_encoder.py`).
> The notebooks were first run on a Databricks workspace (classic cluster, Azure) for scenarios 0 and 1. Scenarios 2 to 5, the SQL alerts and the bundle deployment have **not been verified end to end yet**. Run `00_setup` first: its self-test exercises `from_protobuf` end to end and fails early and clearly if something in your environment differs.

## What is in the bundle

```
proto/        order_event_v1.proto, _v2.proto (compatible), _v3_breaking.proto (on purpose)
descriptors/  compiled descriptor sets (.desc) that from_protobuf reads (also embedded in 00_setup)
notebooks/    _common (helpers), 00_setup, 01_producer, 02_ingestion_stream, 03_scenarios_walkthrough, 99_cleanup
resources/    protobuf_demo_ingestion.yml (the continuous job), alerts.yml (3 SQL alerts), both bundle resources
databricks.yml  the Databricks Asset Bundle: variables, notebook sync, dev target (includes resources/*.yml)
scripts/      build_descriptors.sh, test_wire_encoder.py
```

## Architecture

```
 producer (01)         query 1: bronze_ingest        query 2: silver_decode (foreachBatch)
 protobuf bytes  ──►  raw_events_topic  ──►  bronze_order_events  ──►  from_protobuf(active descriptor)
 (stand-in for Kafka)   (the "topic")        raw bytes + metadata        │
                                              NEVER decoded              ├─► silver_order_events      (good rows, MERGE)
                                                                         ├─► quarantine_order_events  (bad rows + reason)
 decoder_config (1 row: active descriptor + parse mode) ◄── read every batch ──┘    └► ingest_metrics (1 row/batch)
```

**Why a table as the "topic":** a workspace has no Kafka. `raw_events_topic` has the same shape as Kafka records (topic, partition, offset, timestamp, key, value, schema version).
To use a real Kafka/MSK topic, change one widget (see below). Nothing else in the pipeline changes.

**Design choices worth explaining to the customer**

| Choice | Why |
|---|---|
| Bronze stores raw bytes, never decoded | a decoding mistake becomes a replay, not a data loss |
| Decode in a second query (silver) | a bad record can stall silver, but never the landing of data |
| Descriptor read from `decoder_config` on every micro-batch | schema rollout/rollback needs no redeploy, no restart, and the checkpoint stays valid |
| Parse mode `PERMISSIVE` + quarantine | one corrupt record must not stop the stream (see scenario 5 for `FAILFAST`) |
| MERGE on `(topic, partition, offset)` | replays and retries are idempotent: no duplicates |
| `rows_stale_schema` metric from the `schema_version` header | the only way to notice a compatible-but-ignored schema change |

## Prerequisites

* A Unity Catalog workspace (AWS or Azure; the notebooks are cloud-agnostic, only the job's `node_type_id` differs), and a user who can create a schema, tables and a volume in a catalog (default `playground`; change the `catalog` widget if needed).
* Compute for the ingestion job: classic job cluster, **DBR 15.4 LTS or newer**, single-user access mode. `from_protobuf` needs DBR 12.2 LTS+.
* Compute for the other notebooks: any (all-purpose cluster or serverless).
* To deploy with the bundle: Databricks CLI **0.279 or newer** (SQL alerts v2 as bundle resources) and a SQL warehouse for the alerts. SQL alerts v2 are in Public Preview; if you do not see them, enable them on the workspace's Previews page.
* Outbound access is only needed from the workspace UI. The notebooks need no extra libraries.

## Run it

**1. Deploy the bundle** (notebooks, ingestion job and SQL alerts). Prereqs: Databricks CLI 0.279+ and `databricks auth login` (add `-p <profile>` to the commands below if you use a profile).
The SQL warehouse that runs the alerts is looked up **by name** (`migandr-demo`, the `lookup: warehouse` of the `warehouse_id` variable in `databricks.yml`): it must exist and be the only one with that name. Set `alert_email` under `targets.dev.variables` (and `catalog` / `schema` if needed), or pass it with `--var`:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev

# without editing databricks.yml:
databricks bundle deploy -t dev --var="alert_email=you@company.com"
```

* The notebooks are synced to `/Workspace/Users/<you>/protobuf-streaming-demo/notebooks` (`workspace.file_path` in the `dev` target). The sync skips README, scripts, proto and descriptors.
* The job is deployed **paused** (dev mode), named `[dev <you>] protobuf-demo-ingestion`.
* The alerts report an error until step 2 has created the tables they query.

No CLI? Import `notebooks/*.py` from the workspace UI (*Workspace → your folder → Import*; they are Databricks source-format notebooks) and create the job by hand with the settings in `resources/protobuf_demo_ingestion.yml`.

**2. Run `00_setup`** (set `catalog` / `schema` widgets if you do not want `playground.protobuf_demo`). It creates the volume, tables and view, writes the descriptors, and runs a self-test.
You should end with `SELF-TEST PASSED`.

**3. Resume the continuous job** from the Jobs UI (the dev target deploys it paused). If your workspace needs another node type or runtime, change the `node_type_id` / `spark_version` bundle variables and redeploy (defaults: `Standard_D4ds_v5`, valid on Azure; on AWS use e.g. `i3.xlarge` or `m5d.xlarge`).

The job starts the stream and keeps it running. If it fails, Databricks restarts it automatically, resuming from the checkpoints.

**4. Run `03_scenarios_walkthrough`** top to bottom while the job is running. It drives the producer and prints/queries the state after each scenario.
Prefer to try the stream by hand first? Run `01_producer` (scenario `v1_normal`) and notebook `02_ingestion_stream` in two tabs.

**5. When done:** pause the job (it holds a cluster) or run `databricks bundle destroy -t dev` to remove the job and the alerts, then run `99_cleanup` with `confirm = DROP`.

## The scenarios (all in notebook 03)

| # | Scenario | What you will see | Takeaway |
|---|---|---|---|
| 0 | Baseline | silver = 150, quarantine = 0, health `OK` | the pipeline works |
| 1 | Producer ships **v2**, decoder still v1 | no error, silver grows, but has no `payment_method` / `risk_score` / `merchant_*`; health = `ALERT_STALE_DESCRIPTOR`; `peek('v2')` shows the data is there in the bytes | protobuf evolution is *silent*: an old descriptor drops new fields without any error. You need a metric, not an exception |
| 2 | Roll decoder to v2 (`set_decoder_config`) + `reprocess_stale()` | silver gains 4 columns by Delta schema evolution; old rows are NULL there until back-filled from bronze | no restart needed; bronze bytes make the back-fill possible |
| 3 | 25% corrupt messages (truncated, garbage, plain-text JSON, empty) | ~25% to quarantine with a reason, rest to silver, stream keeps running, bronze holds all bytes | contain de-serialization failures, never lose the evidence |
| 4 | Wrong descriptor (`v3_breaking`: field 3 type changed) | every record quarantined (`DESER_FAILED_OR_EMPTY`, decoder `v3_breaking`), ratio ~1.0, health `ALERT_DESER_FAILURES`; roll back + `replay_quarantine(decoder_version="v3_breaking")` recovers all | a wrong descriptor never leaves half-decoded rows in silver: Spark rejects the whole message, so it is quarantined (with `FAILFAST` it would raise). Detection is the quarantine ratio alert |
| 5 | `FAILFAST` (optional) | silver query fails, the continuous job restarts and fails again on the same batch | the poison-pill loop: why not to use the default parse mode in production |

**Monitoring:** `v_pipeline_health` (status per decoder version over the last 15 minutes) and `ingest_metrics` are the two things to put behind a Databricks SQL alert.
This is the observability story for the engagement: *decode failures and schema drift are visible as numbers, not buried in logs.*

## Using a real Kafka / MSK topic instead
(On Azure the equivalent is Event Hubs through its Kafka endpoint; the options differ, the pipeline does not.)

In the job parameters set `source_type = kafka`, `kafka_bootstrap_servers = <brokers>`, and pass authentication through `kafka_options_json`. The reader asks for record headers and takes `schema_version` from a header named `schema_version` (your producers must set it, or you map it from a schema ID, see below).
Example for MSK with IAM auth (check the current Databricks Kafka authentication page for the exact options in your runtime, including service-credential based auth from DBR 16.1):

```json
{
  "kafka.security.protocol": "SASL_SSL",
  "kafka.sasl.mechanism": "AWS_MSK_IAM",
  "kafka.sasl.jaas.config": "shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;",
  "kafka.sasl.client.callback.handler.class": "shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler"
}
```

The compute must reach the brokers: security groups, routes and DNS for classic compute, or NCC private endpoint rules for serverless. This is the usual blocker (see section 10 of the AWS literacy doc).

## Mapping the demo to a production design

* **Schema source.** Here: descriptor files in a UC volume + a one-row config table. Production options: a schema registry (Confluent or Glue). Databricks `from_protobuf` can use a Confluent-compatible registry through options (`schema.registry.address`, `schema.registry.subject`) and has its own schema-evolution mode (`schema.registry.schema.evolution.mode`, default `restart`, which ends the query on a newer schema ID so the job restarts and picks up the new schema). See the Databricks "Read and write protocol buffers" page.
* **`schema_version` header.** Equivalent to the schema ID a registry gives you. The stale-schema metric is the same idea.
* **Compatibility rules** belong in CI on the producer side (buf breaking-change checks, or registry compatibility mode `BACKWARD`/`FULL`): never reuse or retype a field number, only add new fields.
* **Per-environment split.** Run staging and prod as two schemas (or catalogs) with their own volume, checkpoints, topic and service principal. Parameterise `catalog` / `schema`.
* **Service principal.** Run the job as a dedicated service principal that has only: `READ`/`WRITE` on this schema's volume, `CREATE`/`MODIFY`/`SELECT` on its tables, and access to the topic. The demo uses your user for simplicity.

## Caveats and things to verify in your workspace

* **Proto packages.** The demo `.proto` files have no `package` so `messageName` is just `OrderEvent`. If your schemas use packages, pass the fully qualified name and test it (self-test cell) before relying on it.
* **Unset fields are NULL** by default (`emit.default.values = false`), so a legitimate `0` or empty value is also NULL. The demo producer never sends a zero amount. Decide the rule for your real schema.
* **Descriptor path.** The notebooks read descriptors from `/Volumes/...`. If your compute cannot read the volume path for this purpose, copy the `.desc` files to a local path on the driver or DBFS and change `DESC_DIR` in `_common`.
* **Serverless.** Time-based triggers may not be available on serverless in your workspace. Use `trigger_mode = availableNow` in a *continuous* job, or run the pipeline as a Lakeflow pipeline in continuous mode. The demo job uses a classic cluster.
* **Wire-type mismatch.** In scenario 4, `from_protobuf` treats a message whose field has a different wire type than the descriptor as malformed: `FAILFAST` raises `MALFORMED_PROTOBUF_MESSAGE`, and `PERMISSIVE` returns the whole record as NULL (observed on a classic cluster). So it lands in quarantine as `DESER_FAILED_OR_EMPTY`, the same reason as truly corrupt bytes: replay by `decoder_version`, not by reason. A new field the descriptor does not know (scenario 1) is different: it is silently ignored. Also note that `FAILFAST` plus a wrong descriptor poisons the whole stream.
* **Small files.** The producer appends small batches every 2 seconds; that is fine for a demo, and `optimizeWrite` is on for bronze/silver.
* **Cost.** The continuous job keeps a cluster up until you pause it.

## Troubleshooting

| Symptom | Likely cause | Check |
|---|---|---|
| Self-test: file not found / cannot read descriptor | compute cannot read the volume path | volume exists? `dbutils.fs.ls(DESC_DIR)`; single-user cluster with UC; see "Descriptor path" |
| Self-test: `from_protobuf` not found | runtime too old | use DBR 15.4 LTS+ |
| Message not found / class not found | wrong `messageName` | no package in demo; use the full name if you added one |
| `walkthrough` waits forever (`pending records`) | stream not running | job running? check the run page and the stream's last failure |
| Silver does not get new columns after rollout to v2 | autoMerge conf missing | cluster conf `spark.databricks.delta.schema.autoMerge.enabled=true` (set in the job JSON) |
| Everything quarantined with `DESER_FAILED_OR_EMPTY` | wrong descriptor or non-protobuf data on the topic | `peek('v1')`, `peek('v2')`; look at `hex(value)` in quarantine |
| Job restarts in a loop | `FAILFAST` with a corrupt record (scenario 5), or a real error | `set_decoder_config(mode='PERMISSIVE')`; read the failure in the run output |
| Kafka: timeouts | network path to brokers | security groups / routes / NCC; test from a notebook with `nc`-style checks |
