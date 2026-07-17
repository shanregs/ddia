# Chapter 6 — Replication

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Why replicate
Reduce latency (data close to users), increase availability/durability (survive node failure), and scale read throughput. This chapter assumes the whole dataset fits on one machine (contrast with Ch.7 Sharding, for datasets too big for one node).

### Three replication architectures
- **Single-leader**: all writes go through one leader, propagated to followers. Simplest to reason about; the default for Postgres/MySQL. Failover (promoting a follower) is the hard part — risk of **split brain** (two nodes both think they're leader) if done carelessly.
- **Multi-leader**: multiple nodes accept writes, useful for multi-datacenter/geo-distributed setups and offline-capable ("local-first"/sync-engine) apps — but you now must handle **write conflicts** (conflict avoidance, manual resolution, automatic resolution via last-write-wins, CRDTs, or operational transformation).
- **Leaderless** (Dynamo-style — Cassandra, ScyllaDB, Riak): any replica accepts writes; consistency is managed via **quorums** (`w` + `r` > `n`), **read repair**, **hinted handoff**, and background **anti-entropy**. More resilient to partial node failure but weaker default consistency guarantees, and quorum reads/writes don't guarantee linearizability the way people often assume (see Ch.10).

### Synchronous vs asynchronous replication
- Synchronous: leader waits for follower ack before confirming write to client → strong durability, but availability/latency suffers if a follower is slow/down.
- Asynchronous: leader confirms immediately, replicates in background → better latency/availability, but **replication lag** means followers can serve stale reads, and unacknowledged writes can be lost on leader failure.

### Problems from replication lag (read-your-own-writes, monotonic reads, consistent prefix reads)
- **Read-after-write consistency**: a user should see their own write immediately, even if reading from a lagging replica (e.g., route a user's own reads to the leader for a short window, or read from leader after writes to their own data).
- **Monotonic reads**: a user should never see data go "backwards in time" across sequential reads (e.g., always route one user's reads to the same replica).
- **Consistent prefix reads**: writes that are causally related should be seen in the same order by all readers (e.g., an answer shouldn't appear before its question).

## Architect takeaways for Spring Boot / microservices

1. **Default to single-leader replication for your OLTP microservice databases** (standard managed Postgres/MySQL with read replicas) unless you have a specific, measured reason (geo-distribution, extreme write availability needs) to reach for multi-leader or leaderless — the operational and consistency complexity is real and compounding.
2. **If you route reads to replicas for scale (`@Transactional(readOnly=true)` against a read replica DataSource), you must explicitly design for replication lag.** The classic bug: a service writes an entity via the leader, then immediately reads it back from a replica in the same request and gets a stale/404 result. Fix with read-your-writes routing (pin the session to the leader briefly) or by returning the just-written object from the write path instead of re-querying.
3. **Session affinity / sticky routing matters for monotonic reads** — if your API gateway/load balancer round-robins a user's requests across replicas with different lag, users can perceive data "un-happening." Either pin a user's session to one replica or accept and document the eventual-consistency window.
4. **For distributed caches or multi-instance state (Redis Cluster, Hazelcast)** used behind your Spring Boot services, the leader/leaderless trade-off applies just as much as it does to the primary datastore — know which mode you're running and what durability guarantee you're actually getting on a node failure.
5. **If you're building offline-capable mobile/edge features**, multi-leader/CRDT-style conflict resolution (this chapter's "sync engines and local-first software" section) is the right mental model — plan your conflict-resolution strategy (LWW field-level, CRDTs, or app-level merge) at design time, not after the first duplicate-write bug report.
6. **Treat replication-lag/staleness as a monitored SLO**, not an assumption — expose replica lag metrics (most managed DBs provide this) via your observability stack so "why did the user see old data" incidents are diagnosable.
