# Talk script: before the demo (~13-15 min)

This covers sections 1-4 of the talk outline in `demo-runbook.md`. Each slide has:

- **On the slide:** what to put on the slide (keep it short, the audience should listen, not read).
- **Say:** a script you can read out as written. Roughly 130 words per minute, so ~1 minute per 130 words.

| Part | Slides | Minutes |
|---|---|---|
| 1. Why streaming matters for a data engineer | 1-4 | ~3 |
| 2. Kafka basics | 5-11 | ~5 |
| 3. Event Hub vs. Kafka | 12-15 | ~3 |
| 4. What we built: architecture and auth | 16-18 | ~3 |

---

## Part 1: Why streaming matters (~3 min)

### Slide 1: Title

**On the slide**
- Streaming ingestion with Event Hub, Kafka and Databricks
- Your name, date

**Say:**
"Hi everyone. Today we're talking about streaming: what it is, why it keeps showing up in our projects, and how to actually build it on Databricks. First, about fifteen minutes of concepts: why streaming matters, the basics of Kafka, and how Azure Event Hub fits in. Then I'll show you a live demo of a pipeline I built, we'll take questions, and at the end you'll get hands-on with it yourselves in an exercise. You don't need any Kafka experience for this. If you know what a table and a batch job are, you're ready."

### Slide 2: Data doesn't arrive in batches

**On the slide**
- Card payments, website clicks, IoT sensors, app logs, database changes
- Data is created continuously. Batch is a choice we make, not how data arrives.

**Say:**
"Think about where our clients' data comes from: a card payment, a click, a sensor reading, a change in a database. None of these happen once a night. They happen all the time. Batch is a choice we make: we let events pile up and process the pile once a day. Often that's fine. But for fraud detection, live dashboards or alerting, tomorrow is too late. Streaming simply means: process events shortly after they happen."

### Slide 3: Batch vs. streaming is a spectrum

**On the slide**
- Daily batch, hourly batch, micro-batch every few seconds, continuous
- Trade-off: freshness vs. cost and complexity
- Same code can run in different modes

**Say:**
"It's not really batch versus streaming, it's a spectrum: daily, hourly, every few seconds, or always running. The fresher the data, the more you pay: more compute, and more to think about, like duplicates or late messages. The nice thing about Spark Structured Streaming is that the same code runs anywhere on that spectrum. In the demo, one notebook first processes what's waiting and stops, then runs continuously. Same code, one setting changed."

### Slide 4: Why this is a data engineer's job

**On the slide**
- Clients ask for real-time and near-real-time more and more
- Event Hub and Kafka are common sources in Azure and enterprise environments
- New concepts: offsets, checkpoints, duplicates, late and bad data

**Say:**
"So why should we care? First, clients ask for it more and more: 'Can the dashboard be live?' Second, a lot of the data we need already lives in an event platform, very often Event Hub in Azure, or Kafka. If we can't read from those, we can't do the job. Third, streaming brings new questions: where did I stop reading, what if I read something twice, what if a message is broken. That's exactly what goes wrong in production, and that's what today is about."

---

## Part 2: Kafka basics (~5 min)

### Slide 5: What is Kafka?

**On the slide**
- **Kafka = a distributed, append-only log.** New messages are always added at the end.
- **Producers** write events, **consumers** read them, Kafka stores them in between.
- **Decoupling:** producers don't know who reads; consumers read at their own speed.
- Open source (Apache), used by most large companies for event streaming.
- Takeaway: *If a consumer is down, nothing is lost. The messages wait.*

**Say:**
"Apache Kafka is the most widely used platform for streaming data. Think of it as a log. Producers write messages to the end of it, consumers read from it, and Kafka stores everything in between. The big benefit is decoupling. The payment app doesn't need to know who uses its data. The fraud team, analytics, and our Databricks pipeline all read the same data, independently. And if our pipeline is down for an hour, nothing is lost. The messages wait."

### Slide 6: Topics and partitions

**On the slide**
- **Topic** = a named stream of messages, e.g. `payments`, `clicks`. Similar to a table name.
- **Partition** = a topic is split into several independent logs.
- **Why?** Partitions can live on different servers and be read in parallel.
- 4 partitions -> up to 4 consumers reading at the same time.
- Rule: *order is guaranteed only within one partition, never across the whole topic.*

**Say:**
"Messages are organized into topics. A topic is a named stream, like 'payments' or 'clicks', a bit like a table. Each topic is split into partitions, and that's how Kafka scales: partitions can sit on different servers and be read in parallel. One rule to remember: Kafka only guarantees order within a partition. Across partitions, there's no global order. We'll see in a moment why that's usually fine."

### Slide 7: Offsets

**On the slide**
- **Offset** = the position of a message in a partition (0, 1, 2, ...).
- The consumer saves the last offset it processed, per partition.
- **Restart** -> continue from the saved offset: nothing skipped, nothing repeated.
- **Replay** -> go back to an older offset and process again (e.g. after fixing a bug).
- In Spark, offsets are saved in the **checkpoint**.

**Say:**
"Every message in a partition has a sequence number: the offset. Zero, one, two, and so on. The consumer remembers which offset it processed last. If it crashes, it continues from there, so nothing is skipped. And because Kafka keeps the messages, you can also go back to an older offset and process data again. That's called replay, and it's very useful after fixing a bug. In Spark, these offsets are saved in the checkpoint. Remember that word, it comes back a lot."

### Slide 8: Keys

**On the slide**
- A message can carry a **key**, e.g. `user_id` or `account_id`.
- Kafka hashes the key: **same key -> always the same partition**.
- So all events of one account are **in order**, which is what the business usually needs.
- No key -> messages are spread evenly, but there is no ordering per entity.
- In the demo: key = `user_id`, and each user stays on one partition.

**Say:**
"How does Kafka choose the partition? Usually by the message key, like a user ID or account number. The same key always lands in the same partition. That solves the ordering problem. We don't need all payments in the world in order. We need the payments of one account in order. With the account as the key, they're all in one partition, so they're always read in order. In the demo, you'll see each user stay on one partition."

### Slide 9: Consumer groups

**On the slide**
- **Consumer group** = a team of consumers sharing the work for one application.
- **Every group gets all the data**, independently of other groups.
- **Inside a group**, partitions are divided between consumers.
- More consumers than partitions -> the extra consumers sit idle.
- Note: Spark keeps its own offsets in the checkpoint instead of relying on the group.

**Say:**
"Consumers work in consumer groups. Each group gets the full stream, independently. So the fraud team and our Databricks pipeline don't affect each other. Inside a group, the partitions are divided between consumers, so they share the work. With four partitions, a fifth consumer would just sit idle. One detail: Spark doesn't rely on the group to remember its position. It keeps its own offsets in the checkpoint, which is part of how it gets exactly-once."

### Slide 10: Retention, it's a log, not a queue

**On the slide**
- Comparison:

  | Classic message queue | Kafka |
  |---|---|
  | Message is deleted once read | Message stays after it's read |
  | One reader per message | Many consumer groups read the same data |
  | No replay | Replay from any offset within retention |

- **Retention** = how long messages are kept, e.g. 7 days. Then they're deleted.
- Pipeline down longer than retention -> **that data is gone**.
- Takeaway: *agree on retention with the platform owner early.*

**Say:**
"This is a key difference from a classic queue. In a queue, once you read a message, it's gone. In Kafka, reading doesn't delete anything. Messages are kept for a retention period, say seven days. That's what makes many readers, replay and recovery possible. But it's also a limit: if your pipeline is down longer than the retention period, that data is gone. So agree on retention with the platform owner early."

### Slide 11: Delivery guarantees

**On the slide**
- Three levels:

  | Guarantee | Can lose data? | Can duplicate? |
  |---|---|---|
  | At most once | Yes | No |
  | At least once | No | Yes |
  | Exactly once | No | No |

- **How Spark gets exactly-once into Delta:**
  1. The checkpoint records which offsets each batch covers.
  2. Delta writes each batch as one atomic commit.
  3. If a batch fails halfway, it's simply redone, with no duplicates.
- In the demo: stop the stream, send data, restart. Count the rows.

**Say:**
"Last concept: delivery guarantees. At most once means you might lose a message. At least once means you might get a duplicate, for example after a crash. Exactly once means every message counts exactly one time, which is what we want. Spark writing to Delta gives us exactly once, because the checkpoint records the offsets of each batch, and Delta commits each batch all at once. If something fails, the batch is just redone. In the demo, I'll stop the stream and restart it, so you can see it."

---

## Part 3: Event Hub vs. Kafka (~3 min)

### Slide 12: What is Azure Event Hub?

**On the slide**
- **Azure Event Hub** = Microsoft's fully managed service for ingesting event streams.
- **Managed:** no servers to run. You pick a tier and capacity, Azure does the rest.
- **Native protocol:** AMQP.
- **Kafka-compatible endpoint:** Kafka applications can read and write without code changes.
- Only the connection address and credentials change.
- Takeaway: *Event Hub can be used as if it were Kafka. That's what the demo does.*

**Say:**
"Now, Azure Event Hub. It's Microsoft's managed service for ingesting event streams. Managed means no servers: you pick a capacity and Azure handles the rest. Its own protocol is called AMQP, but the important part for us is that Event Hub also has a Kafka-compatible endpoint. Any Kafka application can read and write to it without code changes, just with a different address and credentials. That's exactly what I used in the demo."

### Slide 13: The concepts map almost one to one

**On the slide**

| Kafka | Event Hub |
|---|---|
| Cluster | Namespace |
| Topic | Event Hub |
| Partition | Partition |
| Consumer group | Consumer group |
| Offset | Offset |
| Username / password | `$ConnectionString` / connection string |

**Say:**
"Everything we just learned about Kafka maps almost directly to Event Hub. A Kafka cluster is a namespace in Azure. And a Kafka topic is, confusingly, called an event hub. So inside one namespace, you create one event hub per stream. Partitions, consumer groups and offsets mean the same thing. For login, the username is literally the text dollar-ConnectionString, and the password is the connection string itself. Once you know this mapping, the Kafka and Event Hub docs suddenly fit together."

### Slide 14: What's different

**On the slide**
- **Not Kafka inside:** Microsoft's own system with a Kafka-compatible layer.
  - Reading and writing data works the same.
  - Kafka tooling like Kafka Connect or broker management doesn't apply.
- **Tier matters:** the Kafka endpoint needs **Standard or higher**. Basic doesn't support it.
- **Limits depend on the tier:** number of partitions, retention, throughput.
- Takeaway: *less control than your own Kafka, but much less to operate.*

**Say:**
"There are a few differences you need to know. First, Event Hub isn't Kafka under the hood. It's Microsoft's own system that speaks the Kafka protocol. Reading and writing works great, but Kafka tooling like Kafka Connect doesn't apply. Second, the tier matters. I learned this the hard way: the Basic tier doesn't support the Kafka endpoint at all. You need Standard or higher. Third, partitions, retention and throughput limits depend on the tier, so check them early. In short: less control than your own Kafka, but much less to operate."

### Slide 15: Why we used the Kafka endpoint

**On the slide**
- **Portability:** the demo uses Spark's standard Kafka connector, not an Event Hub-specific one.
- The same code works with:
  - Azure Event Hub
  - Confluent Cloud
  - Amazon MSK
  - Kafka in the client's own data center
- Only the **connection address and credentials** change.
- Takeaway: *learn one pattern, reuse it with every client.*

**Say:**
"So why the Kafka endpoint, and not Event Hub's own connector? Portability. The demo uses Spark's standard Kafka connector. If the next client runs Confluent Cloud, Amazon MSK, or Kafka in their own data center, the same code works. Only the address and credentials change. For a consultancy like us, that's a big win: we learn one pattern and reuse it with every client."

---

## Part 4: What we built (~3 min)

### Slide 16: Architecture

**On the slide**
1. **Send:** a test producer in the notebook sends JSON events (page views, clicks, purchases) to the event hub `poc-events`, using the Kafka protocol over an encrypted connection.
2. **Store:** Event Hub keeps the events in its partitions.
3. **Read and write:** Spark Structured Streaming on Databricks reads the events and writes them to the Delta table `poc_events_bronze` in Unity Catalog.
- **Checkpoint:** Spark saves its offsets in a Unity Catalog volume.
- **Bronze keeps everything:** the original raw message, plus the partition and offset of every row.

**Say:**
"Here's what I built, in three steps. Step one: a small test producer in the notebook sends JSON events, like page views and purchases, to an event hub called poc-events. It uses the Kafka protocol over an encrypted connection. Step two: Event Hub stores the events. Step three: a Spark Structured Streaming job on Databricks reads the events and writes them into a Delta table in Unity Catalog. That's our bronze table, the raw layer. While it runs, Spark saves its offsets, its checkpoint, in a Unity Catalog volume. And one design choice: the bronze table keeps the original raw message, plus the partition and offset of every row. So nothing gets lost, even when a message can't be parsed."

### Slide 17: Authentication and secrets

**On the slide**
- Option 1, used here: SAS connection string, scoped to one event hub
- Option 2: Microsoft Entra ID (OAuth), better for production
- Secret stored in a Databricks secret scope, never in code

**Say:**
"How does Databricks log in to Event Hub? There are two realistic options. The first, which I used, is a SAS key: a connection string that works like a password. I created one that only has access to this single event hub, not the whole namespace, so if it ever leaked, the damage is limited. The second option is Microsoft Entra ID, formerly Azure AD, using OAuth. It avoids long-lived keys, so it's the better choice for production, but it takes more setup, especially because our Databricks workspace runs on AWS, so we can't use Azure managed identities. Whichever option you choose, the secret goes into a Databricks secret scope. It never appears in a notebook, in Git, or in your shell history."

### Slide 18: Over to the demo

**On the slide**
- What you'll see: produce, consume, keys and partitions, restart, continuous mode, bad data, outage and recovery

**Say:**
"That's enough slides. Let me show you how this actually works. In the demo, I'll send events to Event Hub, read them with Spark, and show you the concepts we just talked about: partitions and keys, offsets and checkpoints, exactly-once after a restart, a continuously running stream, what happens with broken messages, and what happens during an outage. Let's switch to the notebook."

---

## Tips for delivering this

- **Rehearse out loud once with a timer.** If Part 2 runs long, shorten slides 9 and 11; the demo shows those concepts anyway.
- **Pause after each slide's last sentence.** It gives people time to ask, and gives you a breath.
- **Point forward to the demo** ("you'll see this in a moment"). It keeps people engaged through the theory.
- **If someone asks something you don't know:** "Good question, I'll check and come back to you." That's completely fine.
