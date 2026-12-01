# Databricks notebook source
# MAGIC %md
# MAGIC # Event Hub -> Delta ingestion (Kafka protocol)
# MAGIC
# MAGIC Reusable template: reads events from an Azure Event Hub via its Kafka-compatible
# MAGIC endpoint using Spark Structured Streaming, and lands them as a bronze Delta table.
# MAGIC
# MAGIC To reuse against a different Event Hub, change only the widget values below,
# MAGIC no code changes needed.
# MAGIC
# MAGIC Includes a small test-event producer (widget-controlled) so the template is
# MAGIC self-contained and can be demoed end-to-end without an external producer.

# COMMAND ----------

# MAGIC %md ## Install dependencies first (before reading any widgets)
# MAGIC
# MAGIC `restartPython()` clears all Python state, so this must run before any
# MAGIC variables are set below, otherwise they'd be wiped out from under later cells.

# COMMAND ----------

# MAGIC %pip install -q confluent-kafka
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Config: widgets and secret
dbutils.widgets.text("eventhub_namespace", "streaming-poc-cintia-ehns", "Event Hub namespace")
dbutils.widgets.text("eventhub_name", "poc-events", "Event Hub name (Kafka topic)")
dbutils.widgets.text("secret_scope", "streaming-poc-cintia", "Databricks secret scope")
dbutils.widgets.text("secret_key", "eventhub-conn-str", "Secret key (SAS connection string)")
dbutils.widgets.text("catalog", "cintia-gordos-catalog", "Target UC catalog")
dbutils.widgets.text("schema", "streaming_poc", "Target UC schema")
dbutils.widgets.text("table", "poc_events_bronze", "Target Delta table")
dbutils.widgets.text("num_test_events", "10", "Number of test events to produce (0 = skip producing)")
dbutils.widgets.text("trigger_interval", "", "Trigger processingTime interval, e.g. '10 seconds' (empty = availableNow batch mode)")
dbutils.widgets.text("max_offsets_per_trigger", "", "maxOffsetsPerTrigger, e.g. '1000' (empty = no limit)")
dbutils.widgets.dropdown("include_bad_event", "false", ["false", "true"], "Also produce one malformed event (demo parse-error handling)")
dbutils.widgets.dropdown("reset_demo", "false", ["false", "true"], "Drop target table + checkpoint before running (replays from earliest)")

eventhub_namespace = dbutils.widgets.get("eventhub_namespace")
eventhub_name = dbutils.widgets.get("eventhub_name")
secret_scope = dbutils.widgets.get("secret_scope")
secret_key = dbutils.widgets.get("secret_key")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
table = dbutils.widgets.get("table")
num_test_events = int(dbutils.widgets.get("num_test_events"))
trigger_interval = dbutils.widgets.get("trigger_interval").strip()
max_offsets_per_trigger = dbutils.widgets.get("max_offsets_per_trigger").strip()
include_bad_event = dbutils.widgets.get("include_bad_event") == "true"
reset_demo = dbutils.widgets.get("reset_demo") == "true"

bootstrap_servers = f"{eventhub_namespace}.servicebus.windows.net:9093"
# .strip() guards against a trailing newline from how the secret was stored
# (e.g. `az ... -o tsv` appends one), an embedded newline breaks the JAAS
# config parser below with a cryptic "Value not specified for key ';'" error.
connection_string = dbutils.secrets.get(scope=secret_scope, key=secret_key).strip()

# COMMAND ----------

# MAGIC %md ## Setup: schema + volume for checkpoints (idempotent)

# COMMAND ----------

# DBTITLE 1,Setup schema, volume and optional reset
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.checkpoints")

checkpoint_path = f"/Volumes/{catalog}/{schema}/checkpoints/{table}"
target_table = f"`{catalog}`.`{schema}`.`{table}`"

if reset_demo:
    # Removing the checkpoint makes the next run start from startingOffsets
    # ("earliest"), i.e. replay everything still inside the Event Hub retention window.
    spark.sql(f"DROP TABLE IF EXISTS {target_table}")
    dbutils.fs.rm(checkpoint_path, True)
    print(f"Reset: dropped {target_table} and removed checkpoint {checkpoint_path}")

# COMMAND ----------

# MAGIC %md ## (Optional) Produce a handful of test events
# MAGIC
# MAGIC Uses the same Kafka-protocol endpoint and credential as the consumer below,
# MAGIC demonstrates the producer side without needing a separate external system.
# MAGIC Set `num_test_events` to 0 to skip this when real data is already flowing.

# COMMAND ----------

# DBTITLE 1,Produce test events
if num_test_events > 0:
    # Uses confluent-kafka (librdkafka) rather than kafka-python: kafka-python's
    # pure-Python protocol implementation has known compatibility gaps with
    # Event Hub's Kafka surface (broker version probing, topic metadata
    # resolution) that cause it to hang until timeout. confluent-kafka is
    # Microsoft's documented/supported client for this scenario.
    import json
    import random
    import time
    import uuid
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": connection_string,
        "client.id": "databricks-poc-producer",
    })

    # run_id makes each producer run identifiable in the target table, so
    # repeated demo runs don't collide on event_id.
    run_id = uuid.uuid4().hex[:8]
    event_types = ["page_view", "click", "add_to_cart", "purchase"]
    delivery = {"ok": 0, "failed": 0}

    def on_delivery(err, msg):
        if err is not None:
            delivery["failed"] += 1
            print(f"Delivery failed: {err}")
        else:
            delivery["ok"] += 1

    for i in range(num_test_events):
        event = {
            "run_id": run_id,
            "event_id": i,
            "event_type": random.choice(event_types),
            "user_id": f"user_{random.randint(1, 5):03d}",
            "produced_at": time.time(),
        }
        # Keyed by user_id: same key -> same partition -> per-user ordering.
        producer.produce(
            eventhub_name,
            key=event["user_id"],
            value=json.dumps(event).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.poll(0)

    if include_bad_event:
        producer.produce(eventhub_name, value=b"{this is not valid json", on_delivery=on_delivery)

    remaining = producer.flush(timeout=30)
    print(f"run_id={run_id}: delivered={delivery['ok']} failed={delivery['failed']} still_queued={remaining} -> '{eventhub_name}'")
    if delivery["failed"] or remaining:
        raise RuntimeError("Not all test events were delivered, see messages above")

# COMMAND ----------

# MAGIC %md ## Consume: Structured Streaming read from Event Hub (Kafka protocol) -> Delta

# COMMAND ----------

# DBTITLE 1,Consume Event Hub stream into bronze Delta
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType

event_schema = StructType([
    StructField("run_id", StringType()),
    StructField("event_id", LongType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("produced_at", DoubleType()),
])

kafka_reader = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option(
        # Databricks shades/relocates its bundled Kafka client classes under
        # "kafkashaded.*", the unshaded org.apache.kafka... class name
        # fails with "unable to find LoginModule class" on Databricks clusters.
        "kafka.sasl.jaas.config",
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="$ConnectionString" password="{connection_string}";',
    )
    .option("subscribe", eventhub_name)
    # Only applies when there is no checkpoint yet; afterwards the checkpoint
    # (not a Kafka consumer group) decides where the stream resumes.
    .option("startingOffsets", "earliest")
    # Timeouts recommended by Microsoft for Kafka clients talking to Event Hub.
    .option("kafka.request.timeout.ms", "60000")
    .option("kafka.session.timeout.ms", "30000")
)

if max_offsets_per_trigger:
    kafka_reader = kafka_reader.option("maxOffsetsPerTrigger", max_offsets_per_trigger)

kafka_df = kafka_reader.load()

# Bronze keeps the raw payload and Kafka metadata next to the parsed fields,
# so malformed records stay inspectable and data can be re-parsed later.
parsed_df = (
    kafka_df
    .select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_value"),
    )
    .withColumn("data", from_json(col("raw_value"), event_schema))
    .select("*", "data.*")
    .drop("data")
    .withColumn("produced_at", col("produced_at").cast("timestamp"))
    # from_json doesn't fail on bad input, it returns nulls: flag it explicitly.
    .withColumn("_parse_error", col("event_id").isNull())
    .withColumn("ingested_at", current_timestamp())
)

trigger_kwargs = {"processingTime": trigger_interval} if trigger_interval else {"availableNow": True}

query = (
    parsed_df.writeStream
    .queryName("eventhub_bronze_ingest")
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(**trigger_kwargs)
    .toTable(target_table)
)

if trigger_interval:
    print(f"Stream running continuously (processingTime={trigger_interval}). "
          f"Call query.stop() to stop it, then re-run this cell to see it resume from the checkpoint.")
else:
    query.awaitTermination()
    print(f"Stream finished. Wrote to {target_table}")

# COMMAND ----------

# DBTITLE 1,Monitor live stream metrics
# Continuous mode (trigger_interval set): re-run this cell while the stream is
# active to show live metrics. These are the numbers you'd wire into alerting.
# Idle triggers report 0 rows, so show the last batch that actually had data
# (from recentProgress, which keeps the last ~100 progress updates).
print("status:", query.status["message"])
progress_list = query.recentProgress
if progress_list:
    print("latest batchId:", progress_list[-1]["batchId"])
    last_data = next((p for p in reversed(progress_list) if p["numInputRows"] > 0), None)
    if last_data is None:
        print("No batch with data yet: produce some events, wait one trigger, re-run.")
    else:
        print(f"\nLast batch with data (batchId {last_data['batchId']}, at {last_data['timestamp']}):")
        print("  numInputRows:          ", last_data["numInputRows"])
        print("  inputRowsPerSecond:    ", round(last_data.get("inputRowsPerSecond") or 0, 1))
        print("  processedRowsPerSecond:", round(last_data.get("processedRowsPerSecond") or 0, 1))
        print("  batch duration (ms):   ", last_data["durationMs"].get("triggerExecution"))
        print("  endOffset per partition:", last_data["sources"][0]["endOffset"])
else:
    print("Stream is starting, re-run in a few seconds.")

# COMMAND ----------

# DBTITLE 1,Verify section
# MAGIC %md ## Verify
# MAGIC
# MAGIC Latest rows, per-run summary, parse errors, key-to-partition mapping, and the Delta commit history written by the stream.

# COMMAND ----------

# DBTITLE 1,Latest ingested rows
display(spark.sql(f"""
    SELECT run_id, event_id, event_type, user_id, partition, offset,
           produced_at, kafka_timestamp, ingested_at, _parse_error
    FROM {target_table}
    ORDER BY ingested_at DESC, partition, offset
    LIMIT 50
"""))

# COMMAND ----------

# DBTITLE 1,Summary per producer run
# Latency is meaningful in continuous mode; in availableNow mode it includes
# the gap between producing and starting the consumer.
display(spark.sql(f"""
    SELECT run_id,
           count(*) AS events,
           sum(CAST(_parse_error AS INT)) AS parse_errors,
           count(DISTINCT partition) AS partitions_used,
           round(avg(unix_millis(ingested_at) - unix_millis(produced_at)) / 1000, 1) AS avg_latency_s,
           max(ingested_at) AS last_ingested_at
    FROM {target_table}
    GROUP BY run_id
    ORDER BY last_ingested_at DESC
"""))

# COMMAND ----------

# DBTITLE 1,Parse errors (dead-letter candidates)
display(spark.sql(f"""
    SELECT partition, offset, kafka_timestamp, raw_value
    FROM {target_table}
    WHERE _parse_error
    ORDER BY kafka_timestamp DESC
"""))

# COMMAND ----------

# DBTITLE 1,Same key always lands on same partition
display(spark.sql(f"""
    SELECT kafka_key AS user_id,
           collect_set(partition) AS partitions,
           count(*) AS events
    FROM {target_table}
    WHERE kafka_key IS NOT NULL
    GROUP BY kafka_key
    ORDER BY kafka_key
"""))

# COMMAND ----------

# DBTITLE 1,Delta commits written by the stream
# Each micro-batch is one atomic Delta commit (operation = STREAMING UPDATE).
display(spark.sql(f"DESCRIBE HISTORY {target_table}")
        .select("version", "timestamp", "operation", "operationMetrics")
        .limit(10))

# COMMAND ----------

# DBTITLE 1,Stop section
# MAGIC %md ## Stop the stream
# MAGIC
# MAGIC Only needed in continuous mode. Re-running the consume cell afterwards resumes from the checkpoint with no gaps or duplicates.

# COMMAND ----------

# DBTITLE 1,Stop active streams
for q in spark.streams.active:
    print(f"Stopping {q.name} ({q.id})")
    q.stop()