# Chapter 12 — Stream Processing

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Transmitting event streams
- **Messaging systems**: direct producer→consumer messaging (AMQP/JMS-style queues) — a message is typically removed once consumed, and load-balancing across consumers is straightforward but replay/multi-consumer patterns are awkward.
- **Log-based message brokers** (Kafka, Pulsar): messages are appended to a durable, ordered, partitioned log and retained for a configurable period; multiple independent consumer groups can each read the whole log at their own pace, and replay is a first-class capability. This is now the dominant pattern for microservice event backbones.

### Databases and streams
- **Keeping systems in sync**: when the same data needs to exist in multiple places (OLTP DB, search index, cache, warehouse), dual-writing from application code is fragile (partial failure between writes) — the reliable pattern is to make one system authoritative and propagate changes as an event stream.
- **Change Data Capture (CDC)**: capturing a database's write-ahead log as a stream of change events (Debezium is the standard open-source implementation) — lets you treat "changes to my OLTP DB" as an event stream without dual-writes or app-level event publishing.
- **State, streams, and immutability**: a database's current state can be viewed as the result of folding/replaying an immutable log of changes — the conceptual bridge between event sourcing (Ch.3), CDC, and stream processing.

### Processing streams
- **Uses of stream processing**: real-time analytics/dashboards, fraud detection, complex event processing, maintaining materialized views/derived data incrementally.
- **Reasoning about time**: **event time** (when the thing actually happened) vs **processing time** (when your system saw it) — these diverge under network delay, retries, and backpressure; windowed aggregations must decide which clock they use and how to handle **late-arriving events** (watermarks).
- **Stream joins**: stream-stream, stream-table, and table-table joins each have different semantics and challenges (e.g., a stream-stream join needs a time window since you can't wait forever for a match).
- **Fault tolerance**: stream processors achieve fault tolerance via checkpointing/state snapshots and replay from the log (leveraging the log-based broker's durability), aiming for at-least-once or effectively-once processing semantics.

## Architect takeaways for Spring Boot / microservices

1. **Kafka (log-based broker) is the default choice for inter-service event backbones in a Spring Boot microservice fleet** — its replay capability means new services/consumers can be added later and still process history, and independent consumer groups let multiple teams consume the same event stream without coordinating with the producer.
2. **Use CDC (Debezium) instead of dual-writing from application code whenever a service needs to publish "this row changed" events.** Writing to your DB and separately publishing a Kafka event in application code is exactly the dual-write hazard this chapter warns about (a crash between the two leaves them inconsistent) — CDC reads the DB's own WAL, or use the **transactional outbox pattern** (write the event to an outbox table in the same local transaction, then relay it) as the lower-infra-dependency alternative.
3. **For real-time stream processing needs (fraud checks, live aggregation, materializing a read model from events), evaluate Kafka Streams (JVM-native, embeds directly in a Spring Boot app) before reaching for a separate cluster like Flink** — Kafka Streams fits naturally into a microservices architecture since each service can own its own stream topology without a separate processing cluster to operate, while Flink is the better choice once you need more advanced windowing/state semantics or very high throughput.
4. **Always design windowed/aggregation logic around event time, not processing time**, and have an explicit policy for late data (drop, side-output, or update-and-emit-correction) — this is a common source of subtly wrong dashboards/metrics in production streaming services.
5. **Stream processing consumer logic must be idempotent and checkpoint-aware**, same as the batch/transaction guidance in Ch.8/11 — a rebalance or restart will replay some messages; design state updates (upserts keyed by event ID, not blind appends) so replay doesn't double-count.
6. **This chapter is the practical foundation for "unbundling the database" (Ch.13)** — think of your Kafka topics plus stream processors as building your own composable, per-service materialized views, rather than a single database doing everything.
