# Chapter 3 — Data Models and Query Languages

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Relational vs Document models
- **Object-relational mismatch**: application objects (Java entities/DTOs) don't map cleanly onto normalized relational tables — this is exactly the impedance mismatch JPA/Hibernate exists to paper over, at the cost of leaky abstractions (N+1 queries, lazy-loading traps, cache coherency surprises).
- **Document model** (JSON-oriented, e.g., MongoDB, Postgres `jsonb`): better locality for one-to-many "tree" structures that are always read together (e.g., a résumé, an order with line items) — one fetch instead of a join.
- **Normalization vs denormalization**: normalize to avoid update anomalies and duplication; denormalize to avoid joins/improve read locality. Many-to-many and many-to-one relationships are naturally relational; document DBs handle them poorly (no real joins, or app-side joins).
- **Star/snowflake schemas** (fact tables + dimension tables): the standard shape for analytical/warehouse models — worth knowing if your service ships events into a warehouse.
- **When to use which**: document model wins when data is naturally tree-shaped, has a 1:1 app-object mapping, and rarely needs joins across records; relational wins when you have many-to-many relationships, need strong consistency/joins, or your access patterns will evolve unpredictably.

### Graph-like models
- **Property graphs** (nodes + edges + properties, queried via **Cypher**), **triple stores** (subject-predicate-object, queried via **SPARQL**), **Datalog** (recursive relational queries), and **GraphQL** (a client-facing query language, not a database model — often confused with graph databases).
- Use when your dominant access pattern is variable-depth relationship traversal (social graphs, fraud detection, recommendation, permission/ACL graphs) — relational recursive CTEs get unwieldy fast for these.

### Event Sourcing and CQRS
- **Event sourcing**: store the sequence of state-changing events as the system of record, rather than just current state; current state is derived by replaying/folding events.
- **CQRS**: separate the write model (commands, normalized/event-sourced) from the read model(s) (denormalized projections optimized per query need).
- These two ideas are core to modern microservice/event-driven architectures — this is the theoretical backbone of Axon Framework, Spring's event-driven patterns with Kafka, and "materialize a read view per bounded context."

### DataFrames, matrices, arrays
- Brief coverage of tabular/numeric data structures used in data science/ML pipelines (pandas/NumPy-style) — less relevant to typical Spring Boot backend work, more relevant if your service borders an ML/analytics pipeline.

## Architect takeaways for Spring Boot / microservices

1. **Choose the model per bounded context, not globally.** It's normal for one microservice to use Postgres relational tables for its transactional core and another to use MongoDB/`jsonb` for a document-shaped aggregate (e.g., a `Cart` or `Profile` aggregate that's always read/written whole) — this is polyglot persistence, and DDIA gives you the vocabulary to justify it in a design review.
2. **JPA/Hibernate entities are a relational abstraction leaking into your domain model.** Be deliberate: for read-heavy denormalized views, consider a separate `@Immutable`/native-query read model or a projection DTO instead of forcing the write-side entity graph to serve reads (this *is* CQRS at small scale).
3. **Event sourcing/CQRS is a trade-off, not a default.** It buys you auditability, temporal queries, and easy read-model rebuilding, at the cost of eventual consistency and operational complexity (event versioning/migration, replay tooling). Reach for it when audit trail or multiple divergent read models are real requirements — not because it's fashionable.
4. **For Kafka-based event-driven services**, treat the emitted domain events as your public schema (see Ch.5 on encoding/evolution) — this is the connective tissue between this chapter's "event sourcing" and the encoding chapter's schema-evolution rules.
5. **Graph databases are a narrow but powerful tool**: reach for Neo4j/JanusGraph-style stores only when your query is fundamentally "traverse relationships of unknown depth" — modeling this in JPA with recursive joins is usually a smell that you've picked the wrong data model for that specific service.
