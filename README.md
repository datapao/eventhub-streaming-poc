# Streaming

Hands-on POC and reusable templates for the "Data Integration / Streaming"
yearly goal: Azure Event Hub integration and Kafka ingestion patterns with
Databricks (target: end of November).

## Contents

- [`templates/eventhub-kafka-ingestion/`](templates/eventhub-kafka-ingestion/) —
  reusable Structured Streaming template: Event Hub (Kafka protocol) → Delta.
- [`docs/streaming-architecture-guidelines.md`](docs/streaming-architecture-guidelines.md) —
  what was built, why, auth tradeoffs, gotchas, and how to reuse it.

## Status

- [x] One Event Hub streaming pipeline (POC), working end-to-end.
- [x] First reusable ingestion template.
- [ ] Second reusable ingestion template, real Kafka target (e.g. MSK) — planned,
      not started.
- [x] Streaming architecture guidelines documented.
- [ ] Reviewed by a senior colleague.
