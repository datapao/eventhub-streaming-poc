# Demo runbook: Event Hub / Kafka / Structured Streaming

Live demo plan for the talk and the hands-on exercise after it, using
[`templates/eventhub-kafka-ingestion/ingest_poc`](../templates/eventhub-kafka-ingestion/).

## Day before (rehearsal)

- [ ] Event Hub namespace is up, **Standard** tier, Kafka enabled; `poc-events` exists.
- [ ] Secret `streaming-poc-cintia / eventhub-conn-str` still resolves (SAS keys may have been rotated).
- [ ] Use the same cluster you'll present on; confirm `confluent-kafka` installs (cell 3).
- [ ] Full dry run: `reset_demo=true` once, then run every act below in order.
- [ ] Set `reset_demo` back to `false`.
- [x] Rehearsal done (Dec 1): Acts 1-11 passed on the demo cluster. Its result was kept as the fallback table `poc_events_bronze_backup` (see **Fallbacks**), then the demo was reset.

## 15 minutes before

- [ ] Start the cluster (cold start takes about 7 minutes).
- [ ] **Event Hub keeps events for only 1 hour.** If anything was produced more than an hour ago and never consumed (for example during an early rehearsal), reset first: set `reset_demo=true`, run **Config** and **Setup**, then set `reset_demo=false` and run **Config** again. Otherwise the first consume can fail, because the checkpoint points at events that no longer exist.
- [ ] Open the notebook, **Clear all outputs**, zoom the browser to 125-150%.
- [ ] Widgets: `num_test_events=10`, `trigger_interval` empty, `include_bad_event=false`, `reset_demo=false`.
- [ ] Run cells 3-6 (pip/restart, config, setup) ahead of time so the demo starts warm.
- [ ] Close tabs that show secrets, Azure keys, or unrelated client data.

## Talk outline

| # | Section | Minutes |
|---|---|---|
| 1 | Why streaming (batch vs. streaming, latency vs. cost) | 3 |
| 2 | Kafka concepts: topic, partition, offset, key, consumer group, retention | 5 |
| 3 | Event Hub vs. Kafka: what maps, what doesn't | 3 |
| 4 | Architecture + auth (SAS vs. Microsoft Entra ID) | 3 |
| 5 | Live demo (acts below) | 15-18 |
| 6 | Gotchas + path to production | 8 |
| 7 | Q&A | 5 |
| 8 | Hands-on exercise (`docs/exercise.md` on `main`) | 30-60 |

Slides 1-4 are scripted in `talk-script.md`. **Before the exercise** (e.g. at the start of Q&A): start the cluster `streaming-exercise-shared` (about 7 minutes cold start) and share the link to `docs/exercise.md`.

Concept mapping slide for section 3:

| Kafka | Event Hub |
|---|---|
| Cluster | Namespace |
| Topic | Event Hub |
| Partition | Partition |
| Consumer group | Consumer group |
| Offset | Offset / sequence number |
| SASL username/password | `$ConnectionString` / SAS connection string |

## Live demo acts

### Ground rules

- Run cells **one at a time**. Never press **Run all**.
- After changing **any** widget, re-run **Config: widgets and secret** before the next cell. The cells read the variables set there, not the widget itself.
- The widget bar shows **labels**, not names:

| Widget name | Label you'll see in the widget bar |
|---|---|
| `trigger_interval` | Trigger processingTime interval, e.g. '10 seconds' (empty = availableNow batch mode) |
| `include_bad_event` | Also produce one malformed event (demo parse-error handling) |
| `reset_demo` | Drop target table + checkpoint before running (replays from earliest) |

Cell names below are the cell titles in the notebook. Starting state: cells 3-6 already run, `trigger_interval` empty, `include_bad_event=false`, `reset_demo=false`.

### Act 1: Config (~1 min)

**Do**
1. Scroll to the widget bar and point at it.
2. Scroll to **Config: widgets and secret** and show the code (don't re-run it).

**Expect:** nothing to run.

**Say:** "Everything that depends on the environment is a widget up here: the Event Hub namespace, the topic, the secret, and the target table. To point this at a different Event Hub, or at a real Kafka cluster, I only change these values, not the code. The connection string comes from a Databricks secret scope, so it never appears in the notebook. One small detail that cost me time: I strip the secret, because the Azure CLI adds an invisible newline when you store it, and that breaks the login."

### Act 2: Produce (~2 min)

**Do**
1. Run **Produce test events**.

**Expect:** `run_id=<8 chars>: delivered=10 failed=0 still_queued=0`.

**Say:** "Now I send ten test events to the Event Hub. I'm using a normal Kafka client library, with the same protocol any Kafka application uses. Every message gets a confirmation back from the broker, and you can see the result here: ten delivered, zero failed. Each run gets its own run ID, so in a minute we can find these exact events in the table."

### Act 3: Consume in batch mode (~2 min)

**Do**
1. Check `trigger_interval` is empty.
2. Run **Consume Event Hub stream into bronze Delta**.
3. Wait for `Stream finished. Wrote to ...` (first run of the day can take ~60 s).

**Expect:** `Stream finished. Wrote to ...poc_events_bronze`.

**Say:** "Now the consumer. This is Spark Structured Streaming with the standard Kafka connector, the same code you would write against Confluent or Amazon MSK. I'm running it with the 'available now' trigger. That means: read everything that's waiting, write it to a Delta table, and stop. You get streaming guarantees, but you only pay for compute while it runs. The first run of the day takes about a minute while things warm up."

### Act 4: Inspect (~2 min)

**Do**
1. Run **Latest ingested rows**.
2. Run **Summary per producer run**.

**Expect:** your `run_id` at the top with 10 events, 0 parse errors.

**Say:** "Here are the rows that just landed. Next to the event fields, every row remembers where it came from in Kafka: the topic, the partition, and the offset. We also keep the original message as raw text. So even if parsing goes wrong, nothing is lost, and we can always re-process it later. In the summary you can see our run ID with exactly ten events."

### Act 5: Keys and partitions (~1 min)

**Do**
1. Run **Same key always lands on same partition**.

**Expect:** each `user_id` has exactly one partition in its `partitions` list.

**Say:** "Each event had a user ID as its key. This table shows that every user always lands on the same partition. That's how Kafka keeps order: events with the same key always go to the same partition, so they are always read in the order they were sent."

### Act 6: Exactly-once restart (~1 min)

**Do**
1. Run **Consume Event Hub stream into bronze Delta** again (don't produce first).
2. Run **Summary per producer run**.

**Expect:** `Stream finished` within a few seconds; summary unchanged, still 10 events for your `run_id`.

**Say:** "What happens if I run the consumer again, without sending anything new? It finishes in a couple of seconds, and we still have ten events. No duplicates. Spark saved its position, the offsets, in a checkpoint, so it only reads what's new. The checkpoint together with Delta gives us exactly-once delivery into the table."

### Act 7: Continuous mode (~4 min)

**Do**
1. Set `trigger_interval` to `10 seconds`.
2. Run **Config: widgets and secret**.
3. Run **Consume Event Hub stream into bronze Delta**. The cell keeps "running" with a streaming dashboard underneath; that's expected.
4. Wait ~15 s until the dashboard shows the stream is active.
5. Run **Produce test events**.
6. Run **Monitor live stream metrics** (any time after ~10 s; it shows the last batch that had data).
7. Run **Summary per producer run**.

**Expect:** monitor shows `numInputRows: 10`; the new `run_id` in the summary with `avg_latency_s` of a few seconds (~2 s in rehearsal).

**Say:** "So far the stream started and stopped. Now I switch it to run continuously, checking for new data every ten seconds. You can see the live dashboard under the cell. While it's running, I send ten more events... and they arrive on their own. I don't re-run anything. This monitor cell shows the numbers you would put an alert on in production: how many rows came in, how fast, and how long the batch took. And the time from sending an event to seeing it in the table is just a few seconds."

### Act 8: Bad data (~3 min)

Stream is still running from Act 7.

**Do**
1. Set `include_bad_event` to `true`.
2. Run **Config: widgets and secret**.
3. Run **Produce test events**.
4. Wait ~10 s.
5. Run **Parse errors (dead-letter candidates)**.

**Expect:** `delivered=11`; top row of the parse-errors table is `{this is not valid json`.

**Say:** "Real data is messy. So now I send ten good events and one broken message that isn't valid JSON. Here's the important part: Spark's JSON parser doesn't throw an error on bad input. It quietly returns empty values. If you don't handle that, bad data just disappears into nulls. So we flag every row that failed to parse, and we keep the original message. Here it is: the broken message, with its exact partition and offset. In production, these rows would go to a separate dead-letter table, with an alert on it."

### Act 9: Stop and resume (~2 min)

**Do**
1. Set `include_bad_event` to `false`.
2. Clear `trigger_interval` (empty).
3. Run **Config: widgets and secret**.
4. Run **Stop active streams**.
5. Run **Produce test events** (the stream is stopped now).
6. Run **Consume Event Hub stream into bronze Delta**.
7. Run **Summary per producer run**.

**Expect:** `Stopping eventhub_bronze_ingest`; `delivered=10` (not 11); `Stream finished`; new `run_id` at the top with exactly 10 events.

**Say:** "Now let's simulate an outage. I stop the stream. While the consumer is down, the producer keeps sending: ten more events. Now I start the consumer again. And here is the new run: exactly ten events. Nothing was lost while it was down, and nothing was duplicated. It picked up exactly where it stopped."

### Act 10: Delta history (~1 min)

**Do**
1. Run **Delta commits written by the stream**.

**Expect:** a list of `STREAMING UPDATE` versions with `numOutputRows` per batch.

**Say:** "Finally, the history of the Delta table. Every batch the stream processed is one commit here, with the number of rows it wrote. Each commit is all or nothing, so a half-written batch never shows up in the table. And because it's Delta, we can go back in time to any of these versions."

### Act 11: Replay (optional, ~1 min)

**Do**
1. Set `reset_demo` to `true`.
2. Run **Config: widgets and secret**.
3. Run **Setup schema, volume and optional reset**.
4. Set `reset_demo` back to `false` and run **Config: widgets and secret** again.
5. Run **Consume Event Hub stream into bronze Delta**.
6. Run **Summary per producer run**.

**Expect:** `Reset: dropped ...`; after consuming, all runs still inside Event Hub retention (1 hour) are back.

**Say:** "One warning before we finish. The checkpoint is the stream's memory. If I delete it, the stream doesn't know where it was, so it starts again from the oldest data the Event Hub still keeps. Here, that's convenient: everything comes back. In production, it means processing days of data again. So protect the checkpoint as carefully as the table itself."

### After the demo

1. Run **Stop active streams**.
2. Set `trigger_interval` empty, `include_bad_event=false`, `reset_demo=false`.
3. Run **Config: widgets and secret**.

## Fallbacks

**Backup table:** `cintia-gordos-catalog.streaming_poc.poc_events_bronze_backup` holds the rehearsal result: 68 rows from 9 runs, 2 parse-error rows, and the full streaming history (4 `STREAMING UPDATE` commits). To use it: set the **table** widget to `poc_events_bronze_backup`, run **Config: widgets and secret**, then run the inspect cells (**Latest ingested rows**, **Summary per producer run**, **Parse errors**, **Same key always lands on same partition**, **Delta commits written by the stream**). Don't run **Setup** with `reset_demo=true` while the widget points at the backup: it would drop it.

| Problem | Fallback |
|---|---|
| Cluster won't start | Walk through the code; there's nothing to query without compute. Tell it as the cold-start story. |
| Producer hangs or times out | Check namespace tier and network; otherwise switch to the backup table and continue from Act 4. |
| `SaslAuthenticationException` | The secret was rotated or the tier is Basic; switch to the backup table and tell the story as gotchas #4/#5. |
| `NameError` on variables | Cells ran out of order after the restart in cell 3: rerun from the config cell (gotcha #1, worth telling as a live example). |
| Stream still running from rehearsal | Run the stop cell. |

## Likely audience questions

- **Why not the native Event Hubs connector?** The Kafka endpoint keeps the code portable to Confluent, MSK, or on-prem Kafka; only the bootstrap servers and auth change.
- **Exactly-once?** End-to-end exactly-once into Delta with checkpoint + idempotent Delta commits; the producer side is at-least-once unless idempotence is enabled.
- **Why not Lakeflow Spark Declarative Pipelines?** Good production option: managed checkpoints, expectations for bad records, built-in monitoring. This POC shows the underlying Structured Streaming mechanics.
- **Cost?** Standard tier is billed per throughput unit-hour plus ingress events; `availableNow` lets you stream without paying for always-on compute.
- **Auth in production?** Microsoft Entra ID OAuth (OAUTHBEARER) instead of SAS; see the auth section in the guidelines doc.
