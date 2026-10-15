# Streaming ingestion architecture guidelines

**Context:** hands-on POC for the "Data Integration / Streaming" yearly goal
(Azure Event Hub + Kafka ingestion patterns with Databricks). This document
covers what was built, why, what it took to get working, and how to reuse it.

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

The stated goal lists two skill areas — Event Hub integration, and Kafka
ingestion patterns — but the Definition of Done only requires **one** pipeline
(Event Hub *or* Kafka). Event Hub exposes a protocol-compatibility layer that
speaks the Kafka wire protocol, so one pipeline against Event Hub's Kafka
endpoint exercises genuine Kafka structured-streaming mechanics
(`format("kafka")`, `subscribe`, consumer offsets, SASL auth, checkpoints) —
not a simulation of them — while only standing up one Azure resource.

**Important nuance for anyone reusing this:** Event Hub is not Kafka
internally. It's a separate, proprietary Microsoft system (native protocol is
AMQP) that added Kafka protocol support as a compatibility layer. This POC
genuinely covers Event Hub integration and the Kafka *consumer-side* API
surface, but not Kafka-specific infrastructure concerns (broker management,
partition rebalancing, Kafka Connect, Confluent Schema Registry). A deliberate
follow-up (see "Next steps") covers that gap with a real Kafka target.

## Infrastructure decisions

- **Subscription:** `Datapao Sandbox`, not `Datapao Main` — confirmed with
  the workspace admin (Ben) as the intended playground subscription,
  independent of the Main Azure workspace's retirement.
- **Resource group:** `cinti-test` (existing personal RG), not a shared
  team RG — avoids touching other people's resources.
- **Event Hub SKU:** must be **Standard** or higher. Basic tier does **not**
  support the Kafka protocol at all (`SaslAuthenticationException: Kafka
  protocol is supported for Standard, Premium and Dedicated SKU only`) —
  this is a hard platform limitation, not a config issue. Minor cost
  difference (~$0.03/hr vs. Basic's ~$0.02/hr at 1 throughput unit).
- **Databricks workspace:** `datapao-aws` (the new, company-standard AWS
  workspace) — the legacy Main Azure workspace is being migrated away from
  per team announcement.

## Auth: SAS key vs. Azure AD OAuth

Event Hub's Kafka endpoint needs machine-to-machine auth (no human present),
so there's no browser-login option. Two real choices:

| | SAS key (used here) | Azure AD OAuth (OAUTHBEARER) |
|---|---|---|
| Secret stored? | Yes — SAS connection string | Yes — client secret/cert (no Managed Identity available cross-cloud from AWS-hosted Databricks) |
| Blast radius if leaked | Scoped to one Event Hub | Scoped to whatever Azure RBAC role is assigned |
| Setup effort | Minutes | App registration + RBAC + custom Kafka OAUTHBEARER callback JAR on the cluster |

Chose the SAS key, scoped to a dedicated authorization rule on the
`poc-events` hub only (not the namespace-wide `RootManageSharedAccessKey`),
stored exclusively in a Databricks secret scope — never written to a file,
notebook, or shell history. Piped directly from `az` into
`databricks secrets put-secret` so the value never became a shell argument:

```bash
az eventhubs eventhub authorization-rule keys list \
  --resource-group <rg> --namespace-name <ns> --eventhub-name <hub> \
  --name <rule-name> --query primaryConnectionString -o tsv \
  | databricks secrets put-secret <scope> <key> --profile <profile>
```

True AAD OAuth is worth revisiting if this pipeline becomes a real production
delivery, since it removes the static secret entirely.

## Gotchas hit while building this (worth knowing before you build the next one)

1. **`dbutils.library.restartPython()` wipes all Python state.** Any
   `%pip install` + restart must happen *before* any variables are set —
   otherwise later cells hit `NameError` on variables defined earlier.
2. **`kafka-python` has compatibility gaps with Event Hub.** It's a
   pure-Python reimplementation of the Kafka protocol, and its broker
   version auto-detection and topic metadata requests both hung against
   Event Hub until timeout. Microsoft's own docs recommend `confluent-kafka`
   (wraps the real C client, librdkafka) instead — switching fixed it.
3. **Databricks shades its Kafka client classes.** The JAAS login module
   must be referenced as `kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule`,
   not the standard `org.apache.kafka...` class name, or you get a cryptic
   "unable to find LoginModule class" error.
4. **CLI-piped secrets can carry a trailing newline.** `az ... -o tsv`
   appends `\n`; piped straight into `databricks secrets put-secret`, that
   newline lands inside the stored secret and breaks JAAS config parsing
   with an opaque "Value not specified for key ';'" error. Fix: `.strip()`
   the secret value when read back in code.
5. **Event Hub Basic tier silently can't do Kafka.** Confirmed only at
   stream-start time, with a clear error message once you get there — but
   easy to not realize up front when following a generic Event Hub
   quickstart.
6. **Single-user cluster identity mismatches.** A personal cluster was
   pinned to `single_user_name` without the email domain, causing every
   command to fail with a `PERMISSION_DENIED` single-user check — a
   workspace provisioning issue unrelated to this pipeline's logic, fixed
   by the workspace admin.

## How this is reusable

See the template's own [README](../templates/eventhub-kafka-ingestion/README.md)
for the parameter reference. In short: every environment-specific value
(namespace, hub/topic name, secret location, destination table) is a notebook
widget, not a hardcoded value — pointing this at a different Event Hub, or a
real Kafka cluster, needs no code changes, only different widget values.

## Path to production (deliberately out of scope for this POC)

This is a POC, scoped to proving the pattern works, not a production
pipeline — the gaps below are known, not accidental. Worth naming explicitly
rather than leaving implicit:

- **Continuous trigger, not `availableNow`.** The pipeline currently uses
  `trigger(availableNow=True)` — process everything currently available,
  then stop. That's the right choice for a POC you run on demand, but a
  production version would run as a standing job with
  `trigger(processingTime="30 seconds")` (or similar), deployed via a
  Databricks Job with its own cluster rather than an ad hoc notebook run,
  so it keeps consuming as new events arrive instead of needing to be
  re-triggered.
- **Schema evolution.** `event_schema` is hardcoded to the POC's demo event
  shape. A real source will add/rename/change fields over time. Production
  would need either a schema registry (Confluent Schema Registry works over
  Event Hub's Kafka endpoint too) or a tolerant ingestion pattern — e.g.
  land the raw JSON string first (schema-on-read), parse into a typed table
  as a separate step, and handle unparseable records explicitly rather than
  letting `from_json` silently null them out.
- **Monitoring.** Right now, success/failure is only visible by checking the
  job run in the Databricks UI after the fact. Production needs: streaming
  query metrics (input rate, processing rate, batch duration — available via
  `query.lastProgress` / `query.status`) wired into whatever the team
  already uses for alerting, plus alerting on consumer lag so a stalled
  pipeline doesn't go unnoticed.
- **Error handling / dead-letter path.** There's currently no handling for
  malformed messages — a record that fails `from_json` parsing just becomes
  nulls in the output row rather than being surfaced or quarantined. A
  production version would route parse failures to a separate dead-letter
  table for inspection instead of silently dropping the detail.

None of these are difficult individually — they're the standard hardening
steps for any streaming pipeline — but doing them for a one-off POC would
have been premature before confirming the core pattern even works.

## Next steps

- **Second reusable template, real Kafka target (not yet started):** build
  the equivalent pipeline against a genuine Kafka deployment — likely Amazon
  MSK, since it's the same cloud as the Databricks workspace (no cross-cloud
  networking) — to get hands-on experience with Kafka-specific concerns this
  Event Hub POC doesn't surface (real broker/partition behavior, Kafka
  Connect, Schema Registry). Planned for later this year if time allows.
- **Revisit AAD OAuth** if/when this pattern is used in a real delivery
  scenario, to remove the static SAS secret.
- **Review:** pending sign-off from a senior colleague.
