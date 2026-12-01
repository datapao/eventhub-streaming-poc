# Event Hub -> Delta ingestion template (Kafka protocol)

Reusable Structured Streaming template that reads from an Azure Event Hub via its
Kafka-compatible endpoint and lands records into a Delta table.

## What it does

1. (Optional) Produces a few test JSON events into the Event Hub, using the same
   Kafka-protocol credential as the consumer, useful for demos/dry runs.
2. Reads from the Event Hub using `spark.readStream.format("kafka")`, the same
   connector and options you'd use against a real Kafka cluster.
3. Writes a bronze Delta table in Unity Catalog (checkpoint in a UC volume). Each row
   keeps the raw payload (`raw_value`) and Kafka metadata (`topic`, `partition`,
   `offset`, `kafka_key`, `kafka_timestamp`) next to the parsed fields, plus a
   `_parse_error` flag for records `from_json` could not parse.

## Prerequisites

- An Event Hub namespace with Kafka enabled (`kafkaEnabled: true` on the namespace).
- A SAS authorization rule on the target hub with `Listen` (+ `Send` if you want to
  use the built-in test producer), scoped to that hub only, not the namespace-wide
  `RootManageSharedAccessKey`.
- That connection string stored as a Databricks secret (never as plaintext):
  ```
  az eventhubs eventhub authorization-rule keys list \
    --resource-group <rg> --namespace-name <ns> --eventhub-name <hub> \
    --name <rule-name> --query primaryConnectionString -o tsv \
    | databricks secrets put-secret <scope> <key> --profile <profile>
  ```
- A Unity Catalog catalog you have `CREATE SCHEMA` rights on.

## Reusing against a different source

Change only the notebook widgets, no code edits needed:

| Widget | Meaning |
|---|---|
| `eventhub_namespace` | Event Hub namespace name (not the full URL) |
| `eventhub_name` | Event Hub name = Kafka topic |
| `secret_scope` / `secret_key` | Where the SAS connection string is stored |
| `catalog` / `schema` / `table` | Delta destination |
| `num_test_events` | Set to `0` once real data is flowing |
| `trigger_interval` | Empty = `availableNow` (process backlog, then stop); e.g. `10 seconds` = run continuously |
| `max_offsets_per_trigger` | Cap records per micro-batch (empty = no limit) |
| `include_bad_event` | `true` = also produce one malformed message, to demo parse-error handling |
| `reset_demo` | `true` = drop the target table and checkpoint first, so the stream replays from `earliest` |

Because this uses the standard Kafka Spark connector, pointing it at a real Kafka
cluster (Confluent, MSK, on-prem) instead of Event Hub only requires changing the
`kafka.bootstrap.servers` / auth options. The read/write logic is unchanged.

## Known limitations (POC scope)

- Classic compute only: on serverless, the Spark Kafka reader can't connect to
  Event Hub in this workspace (the consume cell hangs without an error). Tested
  on DBR 15.4, in dedicated and standard access mode.
- Schema is hardcoded for the demo event shape, swap `event_schema` for your own.
- Auth is a SAS key, not Azure AD OAuth. See
  `docs/streaming-architecture-guidelines.md` for why, and when AAD is worth the
  extra setup.
- Continuous mode is available via `trigger_interval`, but for production it should
  run as a Databricks Job on its own compute, not as an ad hoc notebook command.
- Parse failures are flagged (`_parse_error`) in bronze, not routed to a separate
  dead-letter table.
- `startingOffsets=earliest` only applies to the first run (no checkpoint). After that
  the checkpoint decides where the stream resumes; Event Hub retention (Standard: up to
  7 days) limits how far back a reset can replay.
