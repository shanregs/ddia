# Chapter 5 — Encoding and Evolution

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Formats for encoding data
- **Language-specific formats** (Java serialization, etc.): avoid for anything crossing a service/version boundary — poor cross-language support, fragile versioning, security risk (deserialization exploits).
- **JSON/XML and binary variants**: JSON is the default for REST APIs — human-readable, universally supported, but weakly typed (numbers/dates are ambiguous) and verbose.
- **Protocol Buffers** and **Avro**: schema-driven binary formats built for **evolution** — both support **backward compatibility** (new code can read old data) and **forward compatibility** (old code can read new data) if you follow their rules (e.g., only add optional/new-numbered fields, never repurpose a field tag, provide defaults).
- **The merits of schemas**: an explicit schema (Protobuf/Avro/JSON Schema) documents the contract, enables compatibility checking in CI, and is more compact/faster to parse than schemaless JSON.

### Modes of dataflow
- **Through databases**: your own past writes are read by your future self (and possibly other services) — old and new code versions must coexist during rolling deploys, so schema changes must be backward/forward compatible at the DB level too (this is why "add nullable column" is safe but "rename column" is not, without a migration dance).
- **Through services (REST and RPC)**: client and server are deployed independently and at different times — the API contract must tolerate skew. RPC systems promise "call a remote function like a local one," but network calls fail in ways local calls don't (this foreshadows Ch.9's "trouble with distributed systems").
- **Durable execution and workflows**: orchestration engines (Temporal-style) that make long-running, multi-step business processes resilient to crashes by persisting execution state — increasingly relevant for Saga-style cross-service transactions in microservices.
- **Event-driven architectures**: asynchronous dataflow through a broker (Kafka), where producers and consumers are decoupled in time and don't know about each other directly — the schema of the event is the contract, and evolving it has the same backward/forward-compatibility requirements as an RPC API, but with more independently-evolving consumers to break.

## Architect takeaways for Spring Boot / microservices

1. **Treat every REST/event schema as a versioned public contract the moment more than one service depends on it** — additive-only changes (new optional fields with defaults), never remove/rename/repurpose a field without a deprecation window. This is the single most common source of production incidents in microservice fleets.
2. **Prefer schema-driven serialization (Avro/Protobuf via Confluent Schema Registry, or JSON Schema validation) over "just JSON" for inter-service Kafka topics.** It gives you compile-time/CI-time compatibility checking instead of discovering a breaking change in production when a downstream consumer's deserializer throws.
3. **Rolling deployments mean old and new code run simultaneously** — any DB migration or DTO change must be safe for *both* versions to operate against the schema during the rollout window. Use expand/contract migrations (add new column → dual-write → backfill → switch reads → remove old column) rather than one-shot destructive migrations.
4. **For cross-service business transactions (the classic "order + payment + inventory" problem), this chapter's "durable execution/workflows" is the modern answer to distributed transactions** — favor a Saga orchestrated by a durable workflow engine (or a lightweight in-house state machine persisted to the DB) over attempting distributed 2PC (see Ch.8) across microservice boundaries.
5. **Never use native Java serialization across a service boundary** — it couples both sides to the exact same class bytecode version and is a well-known RCE vector; use Jackson (JSON) or a schema-based binary format instead, which Spring Boot supports natively via `HttpMessageConverter`/`spring-kafka` serializers.
