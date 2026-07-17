# Chapter 7 — Sharding

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Why shard
Once a dataset (or write/read throughput) exceeds what a single node can handle, you split ("shard"/partition) it across multiple nodes. Sharding is usually combined with replication (Ch.6) — each shard has multiple replicas.

### Pros and cons of sharding
Enables horizontal scale beyond a single machine's limits, but adds complexity: cross-shard queries/joins/transactions become expensive or impossible without coordination, and rebalancing is operationally nontrivial.

### Sharding for multitenancy
A common and simpler case: each tenant's data lives entirely within one shard — avoids cross-shard queries as long as tenants don't need cross-tenant analytics.

### Sharding of key-value data
- **By key range**: contiguous key ranges per shard — great for range scans, but risks hot spots if access is skewed toward specific ranges (e.g., timestamp-prefixed keys all hitting the "current" shard).
- **By hash of key**: spreads load evenly, but destroys range-query locality — you can no longer do an efficient range scan without querying every shard.
- **Skewed workloads / hot spots**: even hashing doesn't help if a single key (a celebrity user, a viral item) gets disproportionate traffic — needs application-level mitigation (splitting a hot key into sub-keys, caching).
- **Rebalancing**: automatic (the DB handles shard reassignment as nodes are added/removed) vs manual (operator-triggered) — automatic is more convenient but can cause surprise load spikes during rebalancing if not carefully throttled.

### Request routing
How does a client/gateway know which shard/node owns a given key? Options: a routing tier, a partition-aware client library, or a coordination service (see Ch.10) tracking the shard map.

### Sharding and secondary indexes
- **Local secondary indexes**: each shard indexes only its own data → a query on the secondary index must **scatter-gather** across all shards.
- **Global secondary indexes**: the index itself is partitioned by the indexed field (not the primary key) → faster reads on that field, but writes now need to update a *different* shard than the one holding the primary record, requiring distributed/asynchronous index maintenance.

## Architect takeaways for Spring Boot / microservices

1. **In a microservices world, "sharding" often happens for free at the service-boundary level** — different services already own different data by domain, which is itself a form of manual, domain-driven partitioning. The hard sharding problems in this chapter apply *within* a single service's database once its own dataset outgrows one node (e.g., a multi-tenant SaaS service's Postgres instance).
2. **Choose your Kafka partition key and DB shard key the same way you'd choose a hash-vs-range partition key** — partitioning a Kafka topic by `tenantId` or `userId` (hash) gives even load but loses cross-partition ordering guarantees; think about which ordering guarantees your consumers actually need before picking the key.
3. **Watch for hot-key/hot-partition problems explicitly** in high-traffic services: a single very-active tenant, a trending item ID, or a poorly chosen partition key (e.g., partitioning by date when "today" gets 90% of traffic) can silently overload one shard/partition/Kafka broker while others sit idle. Add a synthetic sub-key (salting) if this is a realistic risk.
4. **Avoid designing features that need cross-shard/cross-partition transactions or joins** — if a query needs to aggregate across all tenants or all shards, that's a strong signal for a separate read-optimized/derived data store (Ch.1, Ch.4) fed by CDC/events, not a live scatter-gather query on the OLTP path.
5. **Global secondary indexes are the sharding-layer analogue of eventual consistency**: if you're building a search/lookup feature "by X" where X isn't your primary partition key, expect (and design for) a short propagation delay between the write and the index being queryable — the same pattern as Elasticsearch/Kafka-based read models synced from a sharded primary store.
