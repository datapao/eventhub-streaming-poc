# Exercise reference solutions (presenter only)

Solutions for `docs/exercise.md`. Variable names match the `ingest_poc` notebook (`catalog`, `schema`, `table`, `target_table`, `checkpoint_path`, `event_types`).

**Tested end to end** on `cintia.gordos cluster` (DBR 15.4) on Dec 1, 2026, against the real Event Hub with a scratch participant table: all levels, including both bonus variants, behave as described below. Error messages are quoted as they appear on DBR 15.4; serverless shows different error codes for the same errors (noted where relevant).

---

## Level 0: Setup

No code. Participants set the **catalog** and **schema** widgets to one of the options in `exercise.md` (A: own catalog + `streaming_poc`, B: `datapao_cns` + `streaming_poc_<name>`, C: a catalog from a workspace admin), and the **table** widget to `poc_events_<name>`. Checkpoint and table names are derived from these in the setup cell, so every participant gets their own.

**Check:** **Summary per producer run** shows the participant's `run_id` with 10 events, 0 parse errors.

**Common problems**
- Consume cell hangs for minutes with no output or error: the notebook is attached to **serverless**. The producer works there, but the Spark Kafka reader never connects to Event Hub (seen in testing, Dec 1). Switch to the cluster and re-run from the top.
- Secret access error in **Config**: the participant needs READ on the `streaming-poc-cintia` secret scope.
- `NameError`: cells run before the install cell's Python restart finished. Re-run from **Config** down.
- Permission error in the setup cell (`CREATE SCHEMA` / `CREATE VOLUME`): they can't create objects in the catalog they picked. Move to the next option (A, then B, then C). For C they ask a workspace admin in the **it-support** channel on Slack, which won't be quick during the session, so pair them with someone for that day.
- They also see other participants' runs in the summary: expected, everyone reads the same Event Hub from `earliest`.

---

## Level 1: Add `amount`

**1. Producer** (**Produce test events**): pick the event type into a variable, then add `amount`.

```python
    for i in range(num_test_events):
        event_type = random.choice(event_types)
        event = {
            "run_id": run_id,
            "event_id": i,
            "event_type": event_type,
            "user_id": f"user_{random.randint(1, 5):03d}",
            "amount": round(random.uniform(5, 500), 2) if event_type == "purchase" else None,
            "produced_at": time.time(),
        }
```

**2. Schema** (**Consume Event Hub stream into bronze Delta**):

```python
event_schema = StructType([
    StructField("run_id", StringType()),
    StructField("event_id", LongType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("produced_at", DoubleType()),
])
```

**3. The expected error** on the next consume (the cell fails with "Some streams terminated before this command could finish!"):

```
[_LEGACY_ERROR_TEMP_DELTA_0007] A schema mismatch detected when writing to the Delta table (Table ID: ...).
To enable schema migration using DataFrameWriter or DataStreamWriter, please set:
'.option("mergeSchema", "true")'.
```

(On serverless the same error starts with `[DELTA_METADATA_MISMATCH]`.)

**4. Fix:** allow the new column on the stream writer.

```python
query = (
    parsed_df.writeStream
    .queryName("eventhub_bronze_ingest")
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(**trigger_kwargs)
    .toTable(target_table)
)
```

**Check:**

```python
display(spark.sql(f"""
    SELECT run_id, event_type, amount
    FROM {target_table}
    ORDER BY ingested_at DESC
    LIMIT 20
"""))
```

Purchases from the new run have an amount; other event types and older rows show `NULL`. (Tested: 2 purchases with amounts 31.74 and 224.01, 8 other events and all 10 rows of the previous run `NULL`.)

**Think-about answer:** if `amount` is only added to the producer, `from_json` silently drops it. No error, the data is just missing. That's why schema changes need to be coordinated with the producer team, or handled with a schema registry.

**Common problems**
- Error persists after adding `mergeSchema`: they edited the cell but didn't re-run it.
- `amount` is always `NULL`: they changed the producer but produced before re-running the producer cell, or forgot the schema.
- `amount` is `NULL` for the whole new run, and the code is correct: with 10 random events, about 1 run in 18 has no `purchase` at all. Produce again.

---

## Level 2: Dead-letter table

New cell at the end of the notebook:

```python
deadletter_table = f"`{catalog}`.`{schema}`.`{table}_deadletter`"
deadletter_checkpoint = f"/Volumes/{catalog}/{schema}/checkpoints/{table}_deadletter"

dlq_query = (
    spark.readStream.table(target_table)
    .filter("_parse_error")
    .select("topic", "partition", "offset", "kafka_timestamp", "raw_value", "ingested_at")
    .writeStream
    .option("checkpointLocation", deadletter_checkpoint)
    .trigger(availableNow=True)
    .toTable(deadletter_table)
)
dlq_query.awaitTermination()

display(spark.table(deadletter_table).orderBy("kafka_timestamp", ascending=False))
```

**Check:** the `{this is not valid json` row is there with its partition and offset. Running the cell again doesn't change the row count (tested: 1 row at partition 0, then still 1 after the second run).

**Think-about answer:** the checkpoint records *this* stream's progress through its source. The dead-letter stream reads the bronze table, the main stream reads Event Hub: different sources, different progress. Sharing one checkpoint would make Spark fail (the checkpoint doesn't match the query) or lose track of what each stream has processed.

**Discussion point:** bad rows are still in bronze too. In production you could either keep bronze as the complete raw record and treat the dead-letter table as a view for alerting (as here), or split them at ingest time with `foreachBatch`.

**Common problems**
- Reusing `checkpoint_path`: error about the checkpoint, or the stream processes nothing. Use a new path.
- Empty table: they didn't produce with `include_bad_event = true` (and re-run **Config**), or didn't run the main consumer before the dead-letter cell.

---

## Level 3: Events per type per minute

New cell:

```python
from pyspark.sql.functions import window

per_minute_table = f"`{catalog}`.`{schema}`.`{table}_per_minute`"
per_minute_checkpoint = f"/Volumes/{catalog}/{schema}/checkpoints/{table}_per_minute"

agg_query = (
    spark.readStream.table(target_table)
    .filter("NOT _parse_error")
    .groupBy(window("produced_at", "1 minute"), "event_type")
    .count()
    .writeStream
    .outputMode("complete")
    .option("checkpointLocation", per_minute_checkpoint)
    .trigger(availableNow=True)
    .toTable(per_minute_table)
)
agg_query.awaitTermination()

display(spark.sql(f"""
    SELECT window.start AS minute, event_type, count
    FROM {per_minute_table}
    ORDER BY minute DESC, event_type
"""))
```

**Check** against a batch query (tested: identical, 14 rows):

```python
display(spark.sql(f"""
    SELECT window(produced_at, '1 minute').start AS minute, event_type, count(*) AS count
    FROM {target_table}
    WHERE NOT _parse_error
    GROUP BY 1, 2
    ORDER BY minute DESC, event_type
"""))
```

**Bonus: append mode with a watermark.** Without a watermark, append mode fails:

```
Append output mode not supported when there are streaming aggregations on streaming DataFrames/DataSets without watermark;
```

(On serverless: `[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION] Invalid streaming output mode: append ...`.)

With a watermark (use a new table and checkpoint):

```python
append_query = (
    spark.readStream.table(target_table)
    .filter("NOT _parse_error")
    .withWatermark("produced_at", "2 minutes")
    .groupBy(window("produced_at", "1 minute"), "event_type")
    .count()
    .writeStream
    .outputMode("append")
    .option("checkpointLocation", per_minute_checkpoint + "_append")
    .trigger(availableNow=True)
    .toTable(per_minute_table.rstrip("`") + "_append`")
)
append_query.awaitTermination()
```

**Bonus answer:** in append mode, a window is written once and never updated. Spark only writes it when it's sure no more data can arrive for it: when the watermark (latest event time seen minus 2 minutes) has passed the end of the window. So the most recent windows are missing until newer events push the watermark forward. (Tested: complete mode had 4 minutes of data, append mode wrote only the oldest one; the 3 newest minutes were still within the 2-minute watermark.) Complete mode doesn't have this problem, but rewrites the whole result every time, which gets expensive as it grows.

**Common problems**
- Using `append` without a watermark: the error above.
- Counts don't match the batch query: the batch query didn't filter out parse errors, or new data arrived between the two queries.
- `window` column is a struct: select `window.start` / `window.end` to display it nicely.
