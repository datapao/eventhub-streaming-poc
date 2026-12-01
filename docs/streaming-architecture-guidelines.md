# Streaming ingestion architecture guidelines

**Context:** POC for Azure Event Hub and Kafka ingestion patterns with
Databricks. This document covers what was built, why, what it took to get
working, and how to reuse it.

## What was built

A Structured Streaming pipeline that reads events from an Azure Event Hub via
its **Kafka-compatible protocol endpoint** and lands them in a Delta table in
Unity Catalog.

```
[test producer]  --(Kafka protocol, SASL_SSL)-->  [Event Hub: poc-events]
                                                          |
                                      (Spark readStream.format("kafka"))
                                                          v
                                        [Delta table: poc_events_bronze]
```

Code: [`templates/eventhub-kafka-ingestion/`](../templates/eventhub-kafka-ingestion/)

## Why Event Hub via the Kafka endpoint, not a separate Kafka pipeline

Event Hub exposes a protocol-compatibility layer that speaks the Kafka wire
protocol. A pipeline against Event Hub's Kafka endpoint exercises genuine
Kafka structured-streaming mechanics (`format("kafka")`, `subscribe`,
partitions and offsets, SASL auth, checkpoints), not a simulation of them, while
only standing up one Azure resource.

Event Hub is not Kafka internally. It's a separate, proprietary Microsoft
system (native protocol is AMQP) that added Kafka protocol support as a
compatibility layer. This POC covers Event Hub integration and the Kafka
consumer-side API surface, but not Kafka-specific infrastructure concerns
(broker management, partition rebalancing, Kafka Connect, Confluent Schema
Registry). Running the same template against a real Kafka cluster would
cover that gap.

## Infrastructure decisions

- **Subscription:** `Datapao Sandbox`.
- **Resource group:** `cinti-test` (existing personal RG), not a shared team
  RG, to avoid touching other people's resources.
- **Event Hub SKU:** must be **Standard** or higher. Basic tier does **not**
  support the Kafka protocol at all (`SaslAuthenticationException: Kafka
  protocol is supported for Standard, Premium and Dedicated SKU only`). This
  is a hard platform limitation, not a config issue. Minor cost difference
  (~$0.03/hr vs. Basic's ~$0.02/hr at 1 throughput unit).
- **Databricks workspace:** `datapao-aws`.

## Auth: SAS key vs. Azure AD OAuth

Event Hub's Kafka endpoint needs machine-to-machine auth (no human present),
so there's no browser-login option. Two real choices:

| | SAS key (used here) | Azure AD OAuth (OAUTHBEARER) |
|---|---|---|
| Secret stored? | Yes, SAS connection string | Yes, client secret/cert (no Managed Identity available cross-cloud from AWS-hosted Databricks) |
| Blast radius if leaked | Scoped to one Event Hub | Scoped to whatever Azure RBAC role is assigned |
| Setup effort | Minutes | App registration, RBAC, custom Kafka OAUTHBEARER callback JAR on the cluster |

Used the SAS key, scoped to a dedicated authorization rule on the
`poc-events` hub only (not the namespace-wide `RootManageSharedAccessKey`),
stored exclusively in a Databricks secret scope, never written to a file,
notebook, or shell history. Piped directly from `az` into
`databricks secrets put-secret` so the value never became a shell argument:

```bash
az eventhubs eventhub authorization-rule keys list \
  --resource-group <rg> --namespace-name <ns> --eventhub-name <hub> \
  --name <rule-name> --query primaryConnectionString -o tsv \
  | databricks secrets put-secret <scope> <key> --profile <profile>
```

AAD OAuth removes the static secret entirely and is worth revisiting for a
real production delivery.

## Gotchas hit while building this

1. **`dbutils.library.restartPython()` wipes all Python state.** Any
   `%pip install` + restart must happen before any variables are set,
   otherwise later cells hit `NameError` on variables defined earlier.
2. **`kafka-python` has compatibility gaps with Event Hub.** It's a
   pure-Python reimplementation of the Kafka protocol, and its broker
   version auto-detection and topic metadata requests both hung against
   Event Hub until timeout. Microsoft's own docs recommend `confluent-kafka`
   (wraps the real C client, librdkafka) instead, which fixed it.
3. **Databricks shades its Kafka client classes.** The JAAS login module
   must be referenced as `kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule`,
   not the standard `org.apache.kafka...` class name, or you get a cryptic
   "unable to find LoginModule class" error.
4. **CLI-piped secrets can carry a trailing newline.** `az ... -o tsv`
   appends `\n`. Piped straight into `databricks secrets put-secret`, that
   newline lands inside the stored secret and breaks JAAS config parsing
   with an opaque "Value not specified for key ';'" error. Fix: `.strip()`
   the secret value when read back in code.
5. **Event Hub Basic tier silently can't do Kafka.** Confirmed only at
   stream-start time, with a clear error message once you get there, but easy
   to miss up front when following a generic Event Hub quickstart.
6. **Single-user cluster identity mismatches.** A personal cluster was pinned
   to `single_user_name` without the email domain, causing every command to
   fail with a `PERMISSION_DENIED` single-user check. A workspace
   provisioning issue unrelated to this pipeline's logic, fixed by the
   workspace admin.
7. **Spark tracks offsets in the checkpoint, not in a Kafka consumer group.**
   `startingOffsets` only matters on the very first run; afterwards the
   checkpoint decides where the stream resumes. Consumer-group lag views in the
   Azure portal won't reflect this stream's progress, so monitor it via
   streaming query metrics instead.
8. **The Spark Kafka reader hangs on serverless.** In this workspace,
   producing from serverless works, but `readStream.format("kafka")` never
   connects to Event Hub: the cell runs for minutes with no error. Use classic
   compute. Tested working on DBR 15.4 in both dedicated (single-user) and
   standard access mode.
9. **Short retention can break a resume.** `poc-events` keeps events for only
   1 hour. If events expire before the stream has read them, its checkpoint
   points at offsets that no longer exist, and the next run can fail with a
   data-loss error (Spark's default `failOnDataLoss=true`). Consume regularly,
   raise retention (Standard tier: up to 7 days), or reset table and checkpoint.
10. **Adding a field needs `mergeSchema`.** A streaming append to an existing
    Delta table rejects new columns (DBR 15.4: `[_LEGACY_ERROR_TEMP_DELTA_0007]
    A schema mismatch detected when writing to the Delta table`) until
    `.option("mergeSchema", "true")` is set on the stream writer.

## How this is reusable

See the template's own [README](../templates/eventhub-kafka-ingestion/README.md)
for the parameter reference. Every environment-specific value (namespace,
hub/topic name, secret location, destination table) is a notebook widget, not
a hardcoded value. Pointing this at a different Event Hub, or a real Kafka
cluster, needs no code changes, only different widget values.

## Path to production (deliberately out of scope for this POC)

This is a POC, scoped to proving the pattern works, not a production
pipeline. The gaps below are known, not accidental.

- **Run continuously as a Job.** The notebook defaults to
  `trigger(availableNow=True)` (process everything available, then stop) and
  supports continuous mode via the `trigger_interval` widget. A production
  version would run continuously as a Databricks Job on its own compute
  (with retries) rather than as an ad hoc notebook command.
- **Schema evolution.** `event_schema` is hardcoded to the POC's demo event
  shape. A real source will add, rename, or change fields over time.
  Production would need either a schema registry (Confluent Schema Registry
  works over Event Hub's Kafka endpoint too) or a tolerant ingestion pattern.
  Bronze already keeps the raw JSON string (`raw_value`), so the next step is
  parsing into a typed silver table as a separate stage.
- **Monitoring.** Right now, success/failure is only visible by checking the
  job run in the Databricks UI after the fact. Production needs: streaming
  query metrics (input rate, processing rate, batch duration, available via
  `query.lastProgress` / `query.status`) wired into whatever the team
  already uses for alerting, plus alerting on consumer lag so a stalled
  pipeline doesn't go unnoticed.
- **Error handling / dead-letter path.** Malformed messages are currently
  flagged with `_parse_error = true` and keep their `raw_value`, so nothing
  is silently lost, but they still land in the bronze table. A production
  version would route them to a separate dead-letter table and alert on it.

None of these are difficult individually, they're the standard hardening
steps for any streaming pipeline, but doing them for a one-off POC would have
been premature before confirming the core pattern works.
