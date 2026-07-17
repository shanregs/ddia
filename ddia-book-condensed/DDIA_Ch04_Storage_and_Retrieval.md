# Chapter 4 — Storage and Retrieval

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Storage and indexing for OLTP
- **Log-structured storage** (LSM-trees, SSTables, compaction — used by Cassandra, RocksDB, LevelDB): writes are cheap sequential appends; reads may need to check multiple files (mitigated by bloom filters); background compaction merges/discards overwritten data. Favors **write-heavy** workloads.
- **B-Trees** (used by Postgres, MySQL/InnoDB, most traditional RDBMSs): fixed-size pages, in-place updates, write-ahead log (WAL) for crash recovery. Favors **predictable read latency** and is the default mental model most Spring Data JPA users are implicitly relying on.
- **B-Trees vs LSM-trees trade-off**: LSM-trees generally give higher write throughput and better compression; B-Trees give more predictable (lower-variance) read latency and mature transactional guarantees. This is a first-order decision when picking a datastore for a new service.
- **Secondary/multicolumn indexes**: every index you add speeds specific reads but slows every write (index maintenance cost) — a direct trade-off you pay for every `@Index` annotation or `CREATE INDEX` you add.
- **Keeping everything in memory**: in-memory databases (Redis, in-memory Postgres extensions) aren't fast merely because "no disk" — durability still requires WAL-to-disk or replication; the real win is avoiding page-cache/serialization overhead.

### Data storage for analytics
- **Cloud data warehouses**, **column-oriented storage**: analytical engines store data column-by-column (not row-by-row) so a query touching 3 of 50 columns reads only those columns — massive I/O savings for aggregate queries, terrible for point lookups/writes (the mirror image of OLTP's row-store optimization).
- **Query compilation & vectorization**: how modern analytical engines get CPU-efficient execution.
- **Materialized views / data cubes**: precomputed aggregates traded against staleness and storage cost — same fundamental trade-off as a Spring `@Cacheable` read model, just at the warehouse layer.

### Multidimensional and full-text indexes
- Full-text search (inverted indexes — Elasticsearch/OpenSearch/Lucene) and **vector embeddings** (similarity/ANN search for ML-driven features like semantic search or RAG) — increasingly relevant if your microservice needs "search by meaning" rather than exact match.

## Architect takeaways for Spring Boot / microservices

1. **Match the storage engine to the workload, per service.** A high-write-throughput event-ingestion service (audit logs, telemetry) is a better fit for an LSM-based store (Cassandra) than for Postgres; a service with complex transactional invariants and moderate write volume is usually better served by a B-Tree RDBMS. Don't default to Postgres-for-everything without checking this trade-off against actual read/write ratios.
2. **Every `@Index`/`@Table(indexes=...)` in your JPA entities is a write-cost decision, not a free lunch** — profile write-heavy tables (e.g., high-frequency event/audit tables) before adding secondary indexes speculatively.
3. **Don't run analytical (aggregate/reporting) queries against your OLTP schema.** This chapter is the *storage-engine-level* justification for the Ch.1 architectural rule: row stores are physically bad at wide scans, so a reporting query against your transactional Postgres table will both be slow and will hurt your OLTP p99 by contending for buffer cache/IO.
4. **For full-text or semantic search features**, don't try to bolt them onto your relational store with `LIKE '%...%'` — that's an anti-pattern against the physical index structure described here; use a purpose-built index (Elasticsearch, pgvector, or a managed vector DB) fed by CDC/events from your system of record.
5. **Materialized/cached read views (Redis, a projection table) are a storage-layer instance of the same staleness-vs-cost trade-off** as Ch.1's derived-data discussion — decide and document your staleness tolerance (TTL, refresh trigger) explicitly.
