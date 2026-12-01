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
dbutils.library.restartPython()

# COMMAND ----------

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

bootstrap_servers = f"{eventhub_namespace}.servicebus.windows.net:9093"
# .strip() guards against a trailing newline from how the secret was stored
# (e.g. `az ... -o tsv` appends one), an embedded newline breaks the JAAS
# config parser below with a cryptic "Value not specified for key ';'" error.
connection_string = dbutils.secrets.get(scope=secret_scope, key=secret_key).strip()

# COMMAND ----------

# MAGIC %md ## Setup: schema + volume for checkpoints (idempotent)

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.checkpoints")

checkpoint_path = f"/Volumes/{catalog}/{schema}/checkpoints/{table}"
target_table = f"`{catalog}`.`{schema}`.`{table}`"

# COMMAND ----------

# MAGIC %md ## (Optional) Produce a handful of test events
# MAGIC
# MAGIC Uses the same Kafka-protocol endpoint and credential as the consumer below,
# MAGIC demonstrates the producer side without needing a separate external system.
# MAGIC Set `num_test_events` to 0 to skip this when real data is already flowing.

# COMMAND ----------

if num_test_events > 0:
    # Uses confluent-kafka (librdkafka) rather than kafka-python: kafka-python's
    # pure-Python protocol implementation has known compatibility gaps with
    # Event Hub's Kafka surface (broker version probing, topic metadata
    # resolution) that cause it to hang until timeout. confluent-kafka is
    # Microsoft's documented/supported client for this scenario.
    import json
    import time
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": connection_string,
    })

    for i in range(num_test_events):
        event = {
            "event_id": i,
            "message": "poc test event",
            "produced_at": time.time(),
        }
        producer.produce(eventhub_name, value=json.dumps(event).encode("utf-8"))

    producer.flush(timeout=30)
    print(f"Produced {num_test_events} test events to '{eventhub_name}'")

# COMMAND ----------

# MAGIC %md ## Consume: Structured Streaming read from Event Hub (Kafka protocol) -> Delta

# COMMAND ----------

from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType

event_schema = StructType([
    StructField("event_id", LongType()),
    StructField("message", StringType()),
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
    .option("startingOffsets", "earliest")
)

if max_offsets_per_trigger:
    kafka_reader = kafka_reader.option("maxOffsetsPerTrigger", max_offsets_per_trigger)

kafka_df = kafka_reader.load()

parsed_df = (
    kafka_df
    .select(from_json(col("value").cast("string"), event_schema).alias("data"), col("timestamp").alias("kafka_timestamp"))
    .select("data.*", "kafka_timestamp")
    .withColumn("ingested_at", current_timestamp())
)

trigger_kwargs = {"processingTime": trigger_interval} if trigger_interval else {"availableNow": True}

query = (
    parsed_df.writeStream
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

# MAGIC %md ## Verify

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {target_table} ORDER BY event_id"))
