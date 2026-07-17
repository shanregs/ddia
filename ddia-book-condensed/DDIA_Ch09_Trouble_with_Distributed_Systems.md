# Chapter 9 — The Trouble with Distributed Systems

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Faults and partial failures
The defining characteristic of distributed systems: **partial failure** — some parts of the system work while others don't, and you often can't tell which. A single-node program either works or crashes entirely (relatively easy to reason about); a distributed system can be in a confusing partially-broken state indefinitely.

### Unreliable networks
- **Limitations of TCP**: TCP guarantees ordered, reliable delivery *on an established connection*, but it can't guarantee the connection stays up, and it can't tell you whether a request that got no response was lost, is still processing, or succeeded but the response was lost.
- **Network faults in practice**: packet loss, asymmetric routing failures, and outright partitions are common at scale, not rare edge cases.
- **Fault detection**: you generally cannot reliably distinguish "the remote node is slow" from "the remote node is dead" from "the network is dropping packets" — this ambiguity is fundamental, not an engineering gap.
- **Timeouts and unbounded delays**: there's no "correct" timeout value — too short causes false-positive failure detection (declaring a healthy-but-slow node dead); too long delays real failure detection. Real networks have no guaranteed maximum delay.
- **Synchronous vs asynchronous networks**: traditional telephone networks (circuit-switched) have bounded latency by design; IP networks (packet-switched) do not — this is a foundational, unavoidable source of uncertainty in distributed systems.

### Unreliable clocks
- **Monotonic vs time-of-day clocks**: time-of-day clocks (`System.currentTimeMillis()`) can jump backward/forward (NTP sync, leap seconds) — never use them to measure elapsed time/durations; use a monotonic clock (`System.nanoTime()`) for that.
- **Clock synchronization/accuracy**: even NTP-synced clocks across machines can drift by tens to hundreds of milliseconds — you cannot assume two machines' clocks agree.
- **Relying on synchronized clocks is dangerous**: using wall-clock timestamps to order events across nodes (e.g., "last-write-wins" conflict resolution by timestamp) can silently drop the "actually last" write if clocks are skewed.
- **Process pauses**: GC pauses, VM/container scheduling pauses, hypervisor live-migration, or even OS-level context-switch delays can pause a process for seconds — invalidating any assumption like "if I successfully renewed my lease 100ms ago, I'm still the leader" (the process could have been paused for 10 seconds between the check and the action).

### Knowledge, truth, and lies
- **The majority rules**: a node can't trust its own judgment alone about being "the leader" or "still alive" — quorum-based decisions (see Ch.10) are needed because any single node's view of the world can be wrong.
- **Distributed locks and leases**: a lease ("I am the leader until time T") is only safe if you can guarantee the holder actually stops acting before T — process pauses make this hard; use **fencing tokens** (a monotonically increasing number issued with each lease, checked by the resource being protected) to safely reject stale lease holders instead of trusting the lease alone.
- **Byzantine faults**: nodes that don't just crash/delay but actively lie/send incorrect data — mostly relevant to adversarial/blockchain contexts, not typical internal microservice fleets (where you generally trust your own nodes not to be malicious, just occasionally buggy or slow).
- **System model and reality**: distributed algorithms are proven correct against a formal model (synchronous/partially synchronous/asynchronous, crash-stop/crash-recovery/Byzantine) — always know which model a given guarantee assumes before trusting it in production.
- **Formal methods and randomized testing**: tools like TLA+ (model checking) and Jepsen-style fault-injection testing exist because these bugs are too subtle to find by code review alone.

## Architect takeaways for Spring Boot / microservices

1. **Every synchronous inter-service call (`RestTemplate`/`WebClient`/Feign/gRPC) can fail in three indistinguishable ways: it never arrived, it arrived but the response was lost, or the callee is just slow.** Design every such call for at-least-once semantics with idempotency on the receiving side — you cannot safely assume "no response" means "didn't happen."
2. **Never use wall-clock time for correctness-critical ordering across services/nodes** (e.g., "last write wins" merge logic based on `Instant.now()` from different JVMs). Prefer a logical clock (version numbers, vector clocks) or route conflicting writes through a single authority — clock skew across containers/nodes/regions is real, even with NTP.
3. **JVM GC pauses are a real instance of "process pauses" in this chapter** — a Spring Boot service holding a distributed lock (Redis lock, ZooKeeper/etcd lease) can be safely holding it, then GC-pause for a few seconds, and come back to find another instance has taken over. Use fencing tokens (a monotonic version passed to the protected resource, e.g., a DB row's `lock_version` checked on write) rather than trusting "I still think I hold the lock."
4. **Set explicit, tuned timeouts on every outbound call** (`WebClient` response timeout, connection pool timeout, `Resilience4j TimeLimiter`) — an unset/default/too-long timeout is one of the most common causes of thread-pool/connection-pool exhaustion cascading into a full outage across a microservice fleet. Pair timeouts with circuit breakers so a slow dependency doesn't just retry forever.
5. **Treat distributed leader-election/locking primitives (e.g., a Spring Boot instance acting as a scheduled-job leader via ShedLock/ZooKeeper/etcd) with explicit skepticism** — verify the library actually implements fencing tokens or an equivalent safety mechanism, not just a naive TTL-based lease, before relying on it to prevent duplicate execution of critical jobs.
6. **This chapter is the theoretical grounding for why microservices are harder to operate correctly than a modular monolith** (Ch.1's caution) — every additional network hop introduces this exact bundle of partial-failure, clock, and timing uncertainty. Factor that operational cost honestly into any monolith-vs-microservices decision.
