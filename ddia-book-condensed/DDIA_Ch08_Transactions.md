# Chapter 8 — Transactions

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### What exactly is a transaction?
- **ACID** — Atomicity (all-or-nothing), Consistency (application-defined invariants preserved — arguably not a DB property at all, more an app-level outcome), Isolation (concurrent transactions don't interfere), Durability (committed data survives crashes). The book stresses that "ACID" is marketed loosely by vendors — always ask *which* isolation level is actually provided.
- **Single-object vs multi-object operations**: a single row update is trivially atomic; true transactional value comes from multi-object atomicity (e.g., updating an order *and* decrementing inventory together).

### Weak isolation levels (and the anomalies they allow)
- **Read committed** (most DBs' default, e.g., Postgres default): no dirty reads, no dirty writes — but allows **non-repeatable reads** (re-reading a row within the same transaction can see a different value).
- **Snapshot isolation / repeatable read**: each transaction reads from a consistent snapshot — prevents non-repeatable reads, but still allows **write skew** (two transactions each read overlapping data, then make disjoint writes that are individually valid but jointly violate an invariant — classic example: two doctors both check "at least one other doctor on call" and both go off-call simultaneously).
- **Preventing lost updates**: concurrent read-modify-write cycles (e.g., `UPDATE counter SET value = value + 1` done as separate read+write in app code) can silently lose one update — fix with atomic DB operations, explicit locking (`SELECT ... FOR UPDATE`), or compare-and-set.
- **Write skew and phantoms**: write skew is a broader category than lost updates; **phantoms** are when a transaction's write affects the result of another transaction's *search query* (not just a row it already read) — much harder to guard against with row-level locks alone.

### Serializability
- **Actual serial execution**: run transactions one at a time, no concurrency at all — feasible only when each transaction is fast and data fits in memory (used by some single-threaded systems, e.g., VoltDB, Redis).
- **Two-phase locking (2PL)**: readers block writers and vice versa via shared/exclusive locks held until commit — gives true serializability but with significant throughput/latency cost and deadlock risk.
- **Serializable snapshot isolation (SSI)**: optimistic approach — run transactions concurrently under snapshot isolation, detect at commit time whether a serializability violation *would* have occurred, and abort/retry if so. Increasingly the preferred approach (e.g., Postgres's `SERIALIZABLE`) because it avoids most locking overhead in the common case.

### Distributed transactions
- **Two-phase commit (2PC)**: a coordinator asks all participants to "prepare," then commits only if all say yes — guarantees atomicity across multiple nodes/systems, but is blocking (a coordinator crash between phases can leave participants stuck holding locks indefinitely) and a well-known source of operational pain.
- **Distributed transactions across different systems** (e.g., a DB + a message queue): even harder — most modern architectures deliberately avoid this in favor of the outbox pattern / event-driven eventual consistency (see Ch.5, Ch.13).
- **Database-internal distributed transactions**: some distributed DBs (CockroachDB, Spanner, YugabyteDB) implement serializable distributed transactions internally, hiding this complexity — a strong reason to consider them when you *do* need genuine cross-partition ACID.
- **Exactly-once message processing, revisited**: ties back to Ch.5's dataflow discussion — "exactly once" in practice usually means "effectively once," achieved via idempotency + at-least-once delivery, not literal exactly-once semantics.

## Architect takeaways for Spring Boot / microservices

1. **Know your actual isolation level, not the marketing term.** Spring's `@Transactional(isolation = ...)` maps directly onto this chapter — the vast majority of Spring Boot apps run at `READ_COMMITTED` (Postgres/MySQL default), which does **not** prevent write skew or lost updates. If your feature has a "check invariant, then act" pattern (e.g., check seat availability then book it), you likely need `SELECT ... FOR UPDATE`, a unique constraint, an atomic `UPDATE ... WHERE` guard, or `SERIALIZABLE` isolation with retry-on-conflict — plain `@Transactional` alone will not save you.
2. **The classic "lost update" bug in Spring apps**: loading an entity, mutating a field in Java, then saving it back is a read-modify-write cycle vulnerable to lost updates under concurrent requests. Prefer atomic SQL updates (`UPDATE ... SET x = x + 1`), optimistic locking (`@Version`), or pessimistic locking (`@Lock(LockModeType.PESSIMISTIC_WRITE)`) depending on contention level.
3. **Avoid distributed transactions (XA/2PC) across microservices — this is close to a hard architectural rule in modern practice**, not just a DDIA suggestion. 2PC's blocking-coordinator failure mode is especially bad in a Kubernetes/cloud environment with frequent pod restarts. Use the **transactional outbox pattern** (write your DB change and an outbox event row in the same local transaction, then relay via CDC/Debezium or a poller to Kafka) plus **Sagas** for cross-service business transactions instead.
4. **"Exactly-once" processing for Kafka consumers is really "idempotent at-least-once."** Design consumers to be safely re-runnable (idempotency keys, upserts instead of inserts, dedup tables) rather than relying on broker-level exactly-once guarantees to hold under every failure mode.
5. **Reach for a distributed SQL database (CockroachDB/Spanner/YugabyteDB) only when you have a genuine cross-partition ACID requirement** that a Saga/eventual-consistency design can't satisfy (e.g., real double-entry ledger invariants across shards) — it's a heavier operational commitment than sharded Postgres + outbox, so justify it against a concrete invariant, per this chapter's trade-off framing.
