# DDIA (2nd Ed.) — Condensed Notes for a Spring Boot Microservices Architect

*Source: "Designing Data-Intensive Applications", 2nd Edition — Kleppmann & Riccomini. Chapters 1–2, distilled and reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

---

## Chapter 1 — Trade-Offs in Data Systems Architecture

### 1. Core framing
- A system is **data-intensive** when the hard problems are volume, complexity of data, rate of change, and consistency-under-failure — not raw CPU. Most microservice backends fall into this category.
- The author's central thesis, worth internalizing as an architect: **there is no universally "best" database or architecture — only trade-offs relative to your access patterns and non-functional requirements.** Every ADR (architecture decision record) you write should be framed this way.

### 2. Operational (OLTP) vs Analytical (OLAP) systems
| Property | Operational (OLTP) | Analytical (OLAP) |
|---|---|---|
| Read pattern | Point lookups by key | Aggregates over huge scans |
| Write pattern | Row-level CRUD | Bulk load / event stream |
| Query shape | Fixed, baked into app code | Ad-hoc, exploratory |
| Data represents | Current state | History over time |
| Size | GB–TB | TB–PB |

**Architect takeaway:** your Spring Boot services (backed by Postgres/MySQL, accessed via Spring Data JPA) are OLTP. Never let analysts run ad-hoc SQL against the same instance — it competes for locks/IO with your transactional workload and has no isolation from your SLAs. This is the architectural justification for CQRS-style read models, materialized views, or shipping data to a warehouse/lake via CDC (Debezium + Kafka is the common Spring ecosystem pattern) instead of querying the OLTP DB directly.

### 3. Data warehousing → data lake → real-time analytics
- Classic pattern: OLTP DBs → **ETL** → data warehouse (separate schema, read-optimized, often columnar).
- Modern pattern: raw data lands in a **data lake** (object storage, schema-on-read) before being transformed — decouples ingestion from schema decisions.
- **HTAP** (hybrid transactional/analytical) systems exist but are usually still architected with logical separation of concerns even when physically co-located.
- **Real-time/product analytics** (Pinot, Druid, ClickHouse) sit between OLTP and classic OLAP: low-latency queries on continuously ingested event streams — relevant if you're building user-facing dashboards fed by Kafka topics your microservices emit.

**Architect takeaway:** if a product feature needs "show me aggregate stats now," don't bolt it onto your OLTP schema — it's a strong signal for a dedicated read-optimized service fed by domain events.

### 4. Systems of record vs derived data
- **System of record**: the authoritative source of truth; when data conflicts, this wins. Normally your OLTP service/DB.
- **Derived data**: caches, indexes, materialized views, read replicas, search indexes — all are redundant copies, reconstructable from the system of record, and always eventually consistent with it.

**Architect takeaway:** in a microservice architecture, be explicit about which service *owns* each entity (system of record) versus which services hold a **local derived/denormalized copy** for autonomy (a core DDD/microservices tenet). Document the reconciliation/refresh path (event-driven, CDC, scheduled sync) — this is where most "why is the data inconsistent" incidents originate.

### 5. Cloud vs self-hosting
- Cloud services trade capex for opex, offload operational expertise, and are strongest when load is spiky/unpredictable (elasticity) or when the team lacks the specialism to run the system well.
- Cloud-native systems separate **storage and compute**, letting you scale each independently — directly analogous to why you'd separate a stateless Spring Boot service (compute) from a managed DB/queue (storage), rather than co-locating state on the app node.
- Risks: vendor lock-in, unpredictable cost at scale, loss of low-level control.

**Architect takeaway:** for microservices specifically, prefer managed data infra (managed Postgres, managed Kafka/MSK, managed Redis) unless you have a strong reason and dedicated ops capability — it lets your team's engineering effort go into the domain logic, not database operations.

### 6. Distributed vs single-node
- Default to a single, well-resourced node until you have a **concrete, measured reason** (load, availability, geographic distribution) to distribute — distribution adds partial failure, network latency, and consistency complexity that a single node doesn't have.
- **Microservices** are one way of decomposing a distributed system along organizational/bounded-context lines (Conway's Law made explicit); **serverless** decomposes along invocation/scaling lines. Both increase the number of network hops and independently-failing components versus a modular monolith.

**Architect takeaway:** the book is explicitly skeptical of distributing/microservicing prematurely — it's presented as a trade-off for team scalability and independent deployability, not a free performance win. This is a good citation to have ready when pushing back on "let's split this into 12 services" without a driving constraint.

### 7. Data, law, and society
- GDPR/CCPA-style regulation, data minimization, and the ethics of what you collect/retain are treated as first-class architectural inputs, not afterthoughts. Right-to-erasure and data-retention requirements have real implications for event-sourced/log-based architectures (e.g., how do you "delete" from an immutable Kafka log or event store?).

**Architect takeaway:** if you're designing an event-sourced or Kafka-centric system, decide your PII/erasure strategy (crypto-shredding, compaction, tombstoning) at design time, not when the first deletion request arrives.

---

## Chapter 2 — Defining Nonfunctional Requirements

### 1. Case study: social network home timeline (fan-out)
Two designs for "show me a feed of posts from people I follow":
- **Fan-out on read**: query-time join across follows + posts. Cheap writes, expensive/slow reads for heavy fan-out.
- **Fan-out on write**: on each post, push into every follower's precomputed timeline. Expensive writes (especially for celebrities with millions of followers — "hot key" problem), cheap/fast reads.
- Real systems (and the book) land on **hybrid**: fan-out on write for most users, fan-out on read (merge at query time) for high-follower accounts.

**Architect takeaway:** this is the canonical example of **read/write trade-off analysis** — anytime you design an API or event consumer, explicitly ask "do I optimize this for write-time cost or read-time cost, and where's the skew?" It maps directly onto CQRS decisions and onto sizing your Kafka consumer groups for materializing views.

### 2. Describing performance correctly
- **Response time** (what the client observes: network + queueing + service time) ≠ **service time** (time doing the actual work) ≠ **latency** (time waiting to be handled).
- **Never use the mean/average** to describe performance — a few slow outliers matter far more to user experience than the average suggests. Use **percentiles** (p50/median, p95, p99, p999).
- **Tail latencies compound**: if a single backend call has a 1% chance of being slow, a request that fan-outs to 20 downstream calls (typical for a composed microservice request) has a much higher chance that *at least one* leg is slow — the overall response time is dominated by the tail, not the average of each hop.

**Architect takeaway (directly actionable for Spring Boot):**
- Instrument every service with **Micrometer + Spring Boot Actuator** and track p95/p99, not just averages, in your dashboards/SLOs.
- For fan-out calls across microservices (WebClient calls, Feign, gRPC), use **timeouts + hedging/retries with jitter** and bulkheads (Resilience4j) — the tail-latency-compounding effect is exactly why a naive synchronous fan-out across N services degrades badly at scale, and why async/parallel calls (via `CompletableFuture`, WebFlux, or virtual threads) matter for keeping the *overall* p99 acceptable even when individual downstream p99s are modest.
- Report SLOs to stakeholders in percentiles ("p99 < 300ms"), not "average response time is 80ms" — the latter hides exactly the pain your users feel.

### 3. Faults, failures, and fault tolerance
- **Fault** = one component deviating from spec. **Failure** = the system as a whole stops providing the required service to the user. A well-designed system tolerates faults so they don't become failures.
- Counterintuitively, deliberately injecting faults (chaos engineering) increases confidence that fault-tolerance mechanisms actually work, rather than being untested code paths.
- **Hardware faults**: tolerated via redundancy (multiple nodes, replicated disks, multi-AZ). Individually rare, but at scale (many machines) become a near-certainty over time — so redundancy is not optional at scale, it's baseline design.
- **Software faults**: correlated bugs (a bad input triggering the same bug across all replicas simultaneously), cascading failures, resource leaks — these are *not* fixed by simple redundancy, since the fault is systemic, not independent per node.
- **Human factors**: most outages trace back to configuration/operator error. Good systems make it easy to do the right thing (safe defaults, staged rollouts, easy rollback) and treat incidents as **learning opportunities, not blame targets** (blameless postmortems).

**Architect takeaway:**
- For hardware-class faults: run ≥3 replicas of stateless services (Kubernetes Deployments), use multi-AZ managed DBs, and don't treat a single instance as fault-tolerant regardless of how "reliable" the box seems.
- For software-class faults: this is the core argument for **circuit breakers (Resilience4j `CircuitBreaker`)**, **canary/staged deploys**, and **feature flags** — because redundant replicas of the *same buggy code* all fail together on a triggering input; you need to be able to stop the blast radius, not just add more copies.
- Build **idempotent** endpoints/consumers (important for Kafka consumers and retried HTTP calls) — retries are your primary fault-tolerance mechanism, and they're unsafe without idempotency.

### 4. Scalability
- Scalability isn't a single number — it's "how does the system cope as **load parameters** (requests/sec, concurrent users, ratio of reads to writes, fan-out size, dataset size) grow?" Always describe load with concrete parameters before discussing "scalability" abstractly.
- **Shared-memory** (vertical scaling, multi-threaded on one box), **shared-disk** (multiple compute nodes over shared storage), **shared-nothing** (independent nodes, each with its own memory/disk, communicating over the network) — shared-nothing is the dominant pattern for horizontally scalable systems and is what most cloud-native databases and microservice fleets are built on.
- General scalability principle: **decompose into smaller, independently-scalable components** — but there's no one-size-fits-all architecture; what works at 1K req/s often needs to be redesigned at 1M req/s. Don't over-engineer for a scale you don't have.

**Architect takeaway:** this is the theoretical backbone for horizontal pod autoscaling of stateless Spring Boot services (shared-nothing compute), and for why you push session/session-affinity state out of the JVM heap into Redis/DB rather than in-memory `HttpSession` — shared-nothing scaling requires statelessness at the compute tier. It's also a good reference for **not** prematurely splitting a monolith "for scalability" before you've actually measured which load parameter is the bottleneck.

### 5. Maintainability — three design principles
- **Operability**: make routine operations (deploys, monitoring, config changes, incident diagnosis) easy for the ops/on-call team. Good logging, observability (traces/metrics/logs — think Micrometer + OpenTelemetry + structured logging in Spring Boot), sane defaults, and self-healing where possible.
- **Simplicity**: manage complexity via good **abstractions** that hide implementation detail behind a clean interface — this reduces the surface area for bugs and the cognitive load of change. This is your architectural justification for layered architecture, hexagonal/ports-and-adapters, and disciplined package boundaries within a Spring Boot service — not for their own sake, but because they *reduce accidental complexity*.
- **Evolvability** (a.k.a. extensibility/modifiability): systems and requirements change constantly, so ease of making future changes safely is itself a design goal. Backward/forward-compatible schemas (Avro/Protobuf on Kafka topics), API versioning, and loosely-coupled service boundaries all serve evolvability.

**Architect takeaway:** these three are a useful checklist to score any design/ADR against — a design that's fast today but hard to operate, hard to reason about, or hard to change is technical debt regardless of its throughput numbers. Worth putting literally as a rubric ("Operability / Simplicity / Evolvability") in design review templates.

---

## Cross-cutting synthesis for your context (JDK 21+, Spring Boot 3.5+, microservices, multithreading)

1. **Every design decision is a trade-off, not a best practice.** Frame ADRs as "we optimized for X at the cost of Y, because our load/consistency requirements are Z" — directly mirrors the book's central thesis.
2. **Separate system-of-record services from derived/read-optimized services explicitly**; use event-driven sync (Kafka + Debezium CDC, or domain events) rather than dual writes.
3. **Measure and report percentiles, not averages** — especially p99 — for any service composing multiple downstream calls; use virtual threads (JDK 21 `Thread.ofVirtual()`) or WebFlux to parallelize fan-out calls and keep tail latency in check without exhausting platform threads.
4. **Design for partial failure from day one**: idempotent handlers, circuit breakers/bulkheads (Resilience4j), retries with backoff+jitter, multi-replica/multi-AZ deployment as baseline, not an afterthought.
5. **Don't distribute/microservice prematurely.** The book explicitly treats single-node-until-proven-otherwise as sound default engineering — a useful counterweight when justifying a modular monolith over a dozen speculative services.
6. **Score designs against Operability / Simplicity / Evolvability**, not just against today's throughput target.

---

*Note: this is a condensed, paraphrased synthesis for personal architecture reference — for full depth (worked examples, diagrams, citations), refer to the original book.*
