# Hands-on exercise: extend the streaming pipeline

Work alone or in pairs. You'll extend the demo notebook step by step. Each level builds on the previous one and has a clear **Done when** check, so you always know if you've succeeded.

| Level | What you build | Time | What you learn |
|---|---|---|---|
| 0. Setup | Run the pipeline into your own table | 10 min | How the pieces fit together |
| 1. New field | Add an `amount` to purchase events | 15 min | Schemas in streaming, and a real-life error |
| 2. Dead-letter table | Move broken messages to their own table | 15 min | Reading a Delta table as a stream, one checkpoint per stream |
| 3. Live aggregation (stretch) | Count events per type per minute | 15-20 min | Windowed aggregations and output modes |

**30 minutes?** Do Level 0 and Level 1. Level 2 if you're fast.
**60 minutes?** Aim for Level 2. Level 3 is a stretch goal, nobody is expected to finish it.

> **Use a classic cluster, not serverless.** On serverless compute, the Spark Kafka reader can't connect to Event Hub here: the consume cell hangs without an error. Producing works, which makes it confusing. Attach the cluster you were given.

**Rules**
- Stuck for more than 5 minutes? Read the hint for your level at the bottom of this page. That's what it's for.
- Run cells one at a time. After changing a widget, re-run the **Config: widgets and secret** cell.
- Everyone reads from the same Event Hub, so you'll also see other people's events. That's normal: filter by your own `run_id` when checking results.

---

## Level 0: Setup (10 min)

1. Clone the repo into your own Git folder and create a branch called `exercise/<your-name>`.
2. Open `templates/eventhub-kafka-ingestion/ingest_poc` and attach the cluster **`streaming-exercise-shared`** (not serverless, see the warning above). If it's stopped, start it: that takes about 7 minutes.
3. Pick where your tables go, using the **first option that works for you**, and set the **catalog** and **schema** widgets:

   | Option | When | `catalog` widget | `schema` widget |
   |---|---|---|---|
   | A. Your own catalog | You have a personal catalog | your catalog | `streaming_poc` |
   | B. Shared sandbox | You can create a schema in `datapao_cns` | `datapao_cns` | `streaming_poc_<your-name>` |
   | C. Request a catalog | Neither A nor B works | the catalog you get | `streaming_poc` |

   To check option B, run `CREATE SCHEMA IF NOT EXISTS datapao_cns.streaming_poc_<your-name>` in the SQL editor. A permission error means: use option C. For option C, ask a workspace admin for a catalog in the **it-support** channel in Teams, **before the session**, as it may take a while.
4. Change the **table** widget to `poc_events_<your-name>`. Leave the other widgets as they are.
   This gives you your own table and your own checkpoint, so you don't break anyone else's stream.
5. Run the cells from top to bottom, one at a time, in batch mode (`trigger_interval` empty). The setup cell creates your schema and its `checkpoints` volume if they don't exist yet.

**Done when:** **Summary per producer run** shows your `run_id` with 10 events and 0 parse errors.

---

## Level 1: Add a new field (15 min)

The business wants to know how much each purchase was worth.

1. In **Produce test events**, add an `amount` field to the event. Give it a random value (for example between 5 and 500) when `event_type` is `purchase`, and leave it out (or `None`) for other event types.
2. In **Consume Event Hub stream into bronze Delta**, add `amount` to `event_schema`.
3. Produce new events and run the consumer.
4. **You will probably get an error.** Read it carefully: what is Delta complaining about, and why? Fix it (see the hint if needed).

**Done when:** a query on your table shows an `amount` for purchase events from your new `run_id`, and `NULL` for the other event types and for older rows.

**Think about:** what would have happened if you'd added the field to the producer, but *not* to `event_schema`?

---

## Level 2: Dead-letter table (15 min)

Right now, broken messages land in the bronze table with `_parse_error = true`. In production, we want them in a separate table so someone can inspect them and alert on them.

1. Add a new cell at the end of the notebook that reads **your bronze table as a stream**, keeps only rows where `_parse_error` is true, and writes them to a new table `poc_events_<your-name>_deadletter`.
2. Use `availableNow` as the trigger, like the main consumer.
3. Set `include_bad_event` to `true`, re-run config, produce, run the main consumer, then run your new cell.

**Done when:** your dead-letter table contains the `{this is not valid json` row with its partition and offset. Run your cell a second time: the row count must not change.

**Think about:** why does your new stream need its own checkpoint location, and what would happen if it shared one with the main consumer?

---

## Level 3 (stretch): Live aggregation (15-20 min)

The business wants a near-real-time view: how many events of each type arrive per minute.

1. Add a cell that reads your bronze table as a stream, keeps only rows without parse errors, and counts events per `event_type` per 1-minute window of `produced_at`.
2. Write the result to `poc_events_<your-name>_per_minute`.
3. Produce a few times and re-run the cell.

**Done when:** the counts in your table match a normal batch `GROUP BY` over the same rows of your bronze table.

**Bonus:** try the other output mode (see hint). Why does the most recent minute not show up immediately?

---

## Wrap-up (last 10 min, everyone together)

Each pair has 2 minutes:
1. How far did you get?
2. What error or surprise did you hit, and how did you solve it?
3. One thing you'd do differently in a real client project.

---

## Hints

Only read the hint for your level when you're stuck.

### Level 0
- Cloning: in your workspace, **Create > Git folder**, paste the repo URL. Create the branch from the Git dialog.
- If **Config** fails reading the secret, tell the presenter: you may be missing access to the secret scope.
- **Permission error in the setup cell** (`CREATE SCHEMA` or `CREATE VOLUME`)? You can't create objects in the catalog you picked. Go to the next option in the table in step 3, re-run **Config**, then the setup cell. If none of the options work, tell the presenter.
- `NameError` after the first cell? The install cell restarts Python. Run the cells after it again, in order.
- **Consume cell runs for minutes without output?** Check the compute selector: if it says *Serverless*, switch to the cluster and run the notebook again from the top.

### Level 1
- Only purchase events get an amount, for example:
  `"amount": round(random.uniform(5, 500), 2) if event_type == "purchase" else None`
  (pick `event_type` into a variable first, so you can use it twice).
- In the schema, `amount` is a `DoubleType()`.
- The error: the stream now writes a column the Delta table doesn't have yet. Delta refuses schema changes unless you allow them. Look up the `mergeSchema` option and add it to the `writeStream`.
- Think-about answer: `from_json` would silently ignore the field. No error, just missing data.

### Level 2
- Reading a Delta table as a stream: `spark.readStream.table(target_table)`.
- Filter with `.filter("_parse_error")`.
- Checkpoint: use a new path, for example `f"/Volumes/{catalog}/{schema}/checkpoints/{table}_deadletter"`.
- Then `.writeStream`, `.option("checkpointLocation", ...)`, `.trigger(availableNow=True)`, `.toTable(...)`, and `.awaitTermination()` on the returned query.
- Think-about answer: the checkpoint stores *this* stream's progress. Two streams sharing one checkpoint would overwrite each other's progress and fail or skip data.

### Level 3
- `from pyspark.sql.functions import window`, then `.groupBy(window("produced_at", "1 minute"), "event_type").count()`.
- An aggregation can't be written in `append` mode without a watermark. Use `.outputMode("complete")`: each run rewrites the whole result table.
- Check with a batch query on your bronze table that groups by `window(produced_at, '1 minute')` and `event_type`.
- Bonus: switch to `append` mode and add `.withWatermark("produced_at", "2 minutes")` before the `groupBy`. A window is only written once Spark is sure no more late data can arrive for it, which is why the latest minute appears later.
