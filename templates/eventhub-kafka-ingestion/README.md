# Event Hub -> Delta ingestion template (Kafka protocol)

Reusable Structured Streaming template that reads from an Azure Event Hub via its
Kafka-compatible endpoint and lands records into a Delta table.

## What it does

1. (Optional) Produces a few test JSON events into the Event Hub, using the same
   Kafka-protocol credential as the consumer — useful for demos/dry runs.
2. Reads from the Event Hub using `spark.readStream.format("kafka")` — the same
   connector and options you'd use against a real Kafka cluster.
3. Writes to a Delta table in Unity Catalog, with a checkpoint stored in a UC volume.

## Prerequisites

- An Event Hub namespace with Kafka enabled (`kafkaEnabled: true` on the namespace).
- A SAS authorization rule on the target hub with `Listen` (+ `Send` if you want to
  use the built-in test producer), scoped to that hub only — not the namespace-wide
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

Change only the notebook widgets — no code edits needed:

| Widget | Meaning |
|---|---|
| `eventhub_namespace` | Event Hub namespace name (not the full URL) |
| `eventhub_name` | Event Hub name = Kafka topic |
| `secret_scope` / `secret_key` | Where the SAS connection string is stored |
| `catalog` / `schema` / `table` | Delta destination |
| `num_test_events` | Set to `0` once real data is flowing |

Because this uses the standard Kafka Spark connector, pointing it at a real Kafka
cluster (Confluent, MSK, on-prem) instead of Event Hub only requires changing the
`kafka.bootstrap.servers` / auth options — the read/write logic is unchanged.

## Known limitations (POC scope)

- Schema is hardcoded for the demo event shape — swap `event_schema` for your own.
- Auth is a SAS key, not Azure AD OAuth — see
  `docs/streaming-architecture-guidelines.md` for why, and when AAD is worth the
  extra setup.
- `trigger(availableNow=True)` processes what's currently available and stops —
  for a continuously running pipeline, switch to `trigger(processingTime=...)`
  and run it as a job instead of an ad hoc notebook command.
