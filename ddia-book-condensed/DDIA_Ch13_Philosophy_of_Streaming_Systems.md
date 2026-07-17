# Chapter 13 — A Philosophy of Streaming Systems

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Data integration
- **Combining specialized tools by deriving data**: no single database is good at everything (transactional writes, full-text search, graph traversal, analytics); real systems combine specialized tools, each holding a *derived* copy of the data optimized for its access pattern — echoing and deepening Ch.1's systems-of-record/derived-data distinction.
- **Batch and stream processing**: both are ultimately the same idea (derive new datasets from input datasets) at different latency points on a spectrum — batch is stream processing with an unbounded window, framed here as complementary, not competing, paradigms (the "Lambda/Kappa architecture" debate lives here).

### Unbundling databases
- **Composing data storage technologies**: instead of one monolithic database doing indexing, caching, and materialized views internally, treat these as independent components wired together by event streams — effectively "unbundling" what a traditional DBMS does internally into separately operable pieces (this is the conceptual ancestor of microservices' per-service datastore + event bus pattern).
- **Designing applications around dataflow**: model your application as a set of derivations — "this read model is a function of that stream of events" — rather than as ad hoc synchronized writes to multiple stores.
- **Observing derived state**: querying a derived view is really "subscribing to (or polling) the output of a continuous query" — the book draws a direct line between a materialized view, a cache, and a client-side subscription (e.g., a live-updating UI) as the same underlying concept at different points in a dataflow graph.

### Aiming for correctness
- **The end-to-end argument for databases**: some correctness guarantees (e.g., true exactly-once effects, deduplication) can only be reliably provided at the application/business level (using an idempotency key that spans the whole request lifecycle), not purely inside any one infrastructure layer — infrastructure-level guarantees (TCP, Kafka "exactly once") are necessary but not sufficient.
- **Enforcing constraints**: uniqueness and other invariants are easy within a single linearizable database, hard across a dataflow of derived/eventually-consistent systems — requires deliberate design (e.g., a single owning service that's the arbiter of the constraint).
- **Timeliness and integrity**: two separable correctness properties — *timeliness* (is the data up to date?) can be temporarily violated (eventual consistency) without violating *integrity* (is the data ever wrong/corrupted/duplicated?), which should never be compromised. A good async architecture accepts weak timeliness while preserving strict integrity.
- **Trust, but verify**: build in auditing/reconciliation (checksums, periodic reconciliation jobs comparing source and derived data) rather than assuming your dataflow pipeline is always correct — treat correctness as something to continuously verify, not just design for once.

## Architect takeaways for Spring Boot / microservices

1. **This chapter is the explicit theoretical justification for the "each microservice owns a datastore + emits events; other services build local derived views" pattern** — use it directly when writing an ADR that argues for event-driven data replication over synchronous cross-service queries or shared databases.
2. **Separate your integrity guarantees from your timeliness guarantees, explicitly, per feature.** For example: an order-confirmation email can be sent a few seconds late (timeliness can bend) but must never be sent twice or reference the wrong order (integrity must not bend). Design idempotency keys and constraint enforcement around the integrity-critical paths, and let async/eventual-consistency absorb the timeliness slack everywhere else.
3. **True "exactly-once" effects require an end-to-end idempotency key carried through the whole flow** (HTTP request → outbox → Kafka → consumer → downstream write) — no single piece of infrastructure (not Kafka's idempotent producer, not your DB's unique constraint alone) gives you this for free across the whole chain; you have to design it deliberately, per this chapter's end-to-end argument.
4. **Add reconciliation jobs for your important derived data** (e.g., a nightly job comparing a search index or read-replica projection against the system of record and alerting/repairing on drift) — treat this as a first-class operational component of any CDC/event-driven read model, not an afterthought.
5. **When justifying "unbundling" a monolith's DB into per-service stores + event streams, use this chapter's framing rather than generic "microservices are good" arguments** — the real justification is that specialized derived stores serve specific access patterns better than one general-purpose DB, and dataflow (not shared DB access) is the safe way to keep them in sync.
