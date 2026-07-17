# Chapter 10 — Consistency and Consensus

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Linearizability
- The strongest single-object consistency guarantee: the system behaves as if there were only one copy of the data, and every operation appears to take effect atomically at some point between its start and end — once a write completes, every subsequent read (by any client) sees it.
- **What makes a system linearizable**: strict recency guarantees, verified by looking for any legal total order of operations consistent with real-time constraints.
- **Relying on linearizability**: needed for things like uniqueness constraints, leader election, and locks — anywhere "everyone must agree on the single current truth right now" matters.
- **Implementing linearizable systems**: single-leader replication *can* be linearizable (if reads go through the leader); leaderless/quorum reads generally are *not* linearizable by default despite intuition (clock/ordering edge cases).
- **The cost of linearizability**: it fundamentally limits availability during a network partition (this is the C vs A tension formalized by the **CAP theorem** — though the book treats CAP as a historically influential but overly simplistic framing, preferring to reason directly about the actual trade-offs) and adds latency since operations must coordinate.

### ID generators and logical clocks
- Generating unique, and sometimes ordered, IDs in a distributed system without a single bottlenecked counter — **logical clocks** (Lamport clocks, vector clocks) capture causal ordering without relying on synchronized wall-clock time (ties back to Ch.9).
- **Linearizable ID generators**: approaches like Twitter Snowflake-style IDs (timestamp + node ID + sequence) trade strict global ordering for scalability.

### Consensus
- The problem of getting multiple nodes to agree on one value, even with node failures — provably impossible to solve deterministically in a fully asynchronous system with even one faulty node (**FLP result**), which is why real systems assume partial synchrony.
- **The many faces of consensus**: leader election, atomic commit, and total order broadcast are all reducible to consensus.
- **Consensus in practice**: Raft, Paxos, and Zab are the standard algorithms; most engineers should use a battle-tested implementation (etcd/ZooKeeper) rather than implement consensus themselves.
- **Coordination services**: ZooKeeper/etcd/Consul package consensus as reusable primitives (leader election, distributed locks with fencing tokens, service discovery, configuration) so application teams don't have to implement Raft/Paxos themselves.

## Architect takeaways for Spring Boot / microservices

1. **Most Spring Boot microservices don't need linearizability at the application layer — they need it at specific, narrow points** (a uniqueness check, a leader-election flag for a scheduled job, a distributed lock). Identify those points explicitly and back them with a real coordination service (etcd/ZooKeeper via Curator, or a DB unique constraint) rather than trying to make the whole system linearizable, which is neither necessary nor affordable at scale.
2. **Use a proven coordination service, don't hand-roll consensus.** For leader election among service instances (e.g., "only one pod should run this cron job"), use ShedLock, Spring Integration's leader election support, or etcd/ZooKeeper directly — never attempt a custom Raft/Paxos-like protocol in application code.
3. **For distributed unique/sequential IDs** (order numbers, correlation IDs) across horizontally-scaled service instances, prefer a Snowflake-style generator or DB sequence/UUID over any scheme that assumes synchronized clocks across JVMs — ties directly to Ch.9's warning about wall-clock reliability.
4. **CAP theorem talk is a yellow flag in design discussions** — this chapter (consistent with the book's general stance) treats CAP as too coarse to drive real decisions; instead, reason concretely about *which specific operations* need linearizability/strong consistency and which can tolerate staleness, and make that trade-off explicit per-endpoint rather than declaring the whole service "CP" or "AP."
5. **When using a distributed lock library, confirm it provides fencing tokens** (see Ch.9) — many popular "distributed lock" implementations built on Redis (naive `SETNX`) do not provide real linearizable locking guarantees under process pauses/clock drift; if correctness genuinely depends on mutual exclusion, use Redlock's documented caveats or a proper consensus-backed lock (etcd/ZooKeeper) instead.
