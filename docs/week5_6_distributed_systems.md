# Weeks 5–6 — Distributed Systems Theory & Consistency Labs

> **Phase 2 | Dates: Jun 14–27 | DDIA Ch.7, 8, 9**
> **Udemy: Fault Tolerance, Consistency Models, Distributed Consensus, CAP/PACELC**

---

## Table of Contents

1. [Theory — DDIA Ch.8: Trouble with Distributed Systems](#1-theory--ddia-ch8-trouble-with-distributed-systems)
2. [Theory — DDIA Ch.9: Consistency & Consensus](#2-theory--ddia-ch9-consistency--consensus)
3. [Theory — DDIA Ch.7: 2PC vs Saga](#3-theory--ddia-ch7-2pc-vs-saga)
4. [Theory — CAP/PACELC Analysis](#4-theory--cappacelc-analysis)
5. [Theory — Distributed Locks & Fencing Tokens](#5-theory--distributed-locks--fencing-tokens)
6. [Theory — Vector Clocks & Causality](#6-theory--vector-clocks--causality)
7. [Infrastructure — Phase 2 Lab Stack](#7-infrastructure--phase-2-lab-stack)
8. [Practice Labs — Week 5](#8-practice-labs--week-5)
9. [Practice Labs — Week 6](#9-practice-labs--week-6)
10. [ADR Templates](#10-adr-templates)
11. [Key Tradeoffs](#11-key-tradeoffs)
12. [Weeks 5–6 Self-Assessment](#12-weeks-56-self-assessment)
13. [Further Reading & External References](#13-further-reading--external-references)

---

## 1. Theory — DDIA Ch.8: Trouble with Distributed Systems

### 1.1 The Fundamental Problem

```
┌─────────────────────────────────────────────────────────────────┐
│              Partial Failure — The Core Distinction             │
│                                                                 │
│  Single machine: fails WHOLE or works WHOLE                     │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  If CPU crashes → entire system stops. Clean, detectable│   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Distributed system: PARTIAL failure is the norm                │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Node A → message → Node B                             │   │
│  │                                                         │   │
│  │  Request may be:                                        │   │
│  │    1. Lost (network drops packet)                       │   │
│  │    2. Delayed (congested route, queued)                 │   │
│  │    3. Processed but ACK lost (request succeeded!)       │   │
│  │    4. Processed twice (retry after timeout)             │   │
│  │                                                         │   │
│  │  Node A CANNOT TELL which scenario occurred!           │   │
│  │  This is why idempotency keys are mandatory.           │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  DDIA's key insight: "Supercomputers crash-stop.                │
│  Distributed systems have partial failures everywhere."         │
│  → Design for partial failure as the NORMAL case, not edge.    │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 Network Faults — The Reality

```
┌─────────────────────────────────────────────────────────────────┐
│              Network Fault Taxonomy                             │
│                                                                 │
│  TYPE 1: Packet loss                                            │
│    Cause: NIC error, congested router, faulty cable             │
│    Effect: Request never arrives; timeout on sender             │
│    Solution: Retry with exponential backoff + jitter            │
│                                                                 │
│  TYPE 2: Unbounded delay                                        │
│    Cause: TCP retransmit, GC pause, CPU context switch          │
│    Effect: Request arrives "late" — may violate SLA             │
│    Solution: Timeout, circuit breaker, hedge requests           │
│                                                                 │
│  TYPE 3: Asymmetric partition                                   │
│    Cause: Firewall rule, NIC failure on one side                │
│    Effect: A can reach B, B cannot reach A (unidirectional)     │
│    Hard to detect: ping works, but TCP session stalls           │
│                                                                 │
│  TYPE 4: Gray failure                                           │
│    Cause: Disk latency spike, memory pressure                   │
│    Effect: Node is up but slow — appears healthy to health check │
│    Solution: Latency-based health checks (not just liveness)    │
│                                                                 │
│  TOXIPROXY simulates all of these:                              │
│    latency:    adds fixed delay + jitter                        │
│    bandwidth:  limits bytes/sec (simulates congestion)          │
│    timeout:    connection hangs forever                         │
│    slicer:     splits TCP packets (causes parsing issues)       │
│    reset_peer: sends RST (abrupt connection kill)               │
└─────────────────────────────────────────────────────────────────┘
```

### 1.3 Timeouts — The Unsolvable Problem

```
┌─────────────────────────────────────────────────────────────────┐
│              Timeout Dilemma                                    │
│                                                                 │
│  Short timeout (e.g., 100ms):                                   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Pros: Fast failure detection, quick failover           │   │
│  │  Cons: False positives — GC pause, momentary spike      │   │
│  │        triggers unnecessary retry/failover              │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Long timeout (e.g., 30s):                                      │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Pros: Tolerates slow nodes, fewer false positives      │   │
│  │  Cons: Slow failure detection                           │   │
│  │        30s × N retries = user waits forever             │   │
│  │        Resources held during wait                       │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  DDIA conclusion: No perfect timeout. Use:                      │
│  1. Exponential backoff: 100ms → 200ms → 400ms → 800ms         │
│  2. Jitter: add random(0, 100ms) to prevent thundering herd     │
│  3. Circuit breaker: stop trying after N failures               │
│  4. Hedge requests: send to 2 nodes, take first response        │
│                                                                 │
│  Spring Retry config:                                           │
│  @Retryable(maxAttempts=3,                                      │
│    backoff=@Backoff(delay=100, multiplier=2, maxDelay=1000,     │
│                     random=true))                               │
└─────────────────────────────────────────────────────────────────┘
```

### 1.4 Unreliable Clocks

```
┌─────────────────────────────────────────────────────────────────┐
│              Why Wall Clocks Fail in Distributed Systems        │
│                                                                 │
│  Wall clock (System.currentTimeMillis()):                       │
│  ├── Can jump BACKWARDS (NTP correction)                        │
│  ├── Drift of 10ms–100ms per day between nodes                 │
│  ├── "Last write wins" based on timestamp → wrong winner        │
│  └── 10ms clock skew → 10ms window where ordering is undefined  │
│                                                                 │
│  Monotonic clock (System.nanoTime()):                           │
│  ├── Never goes backward on same JVM                           │
│  ├── Useful for measuring elapsed time (Duration.between)       │
│  └── NOT comparable across JVM instances — different epoch      │
│                                                                 │
│  Real consequence — "Last Write Wins" with clocks:              │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Node A writes key=X value=1 at T=100ms                │   │
│  │  Node B writes key=X value=2 at T=99ms (clock skew)    │   │
│  │  LWW discards value=2 (T=99 < T=100) → WRONG!         │   │
│  │  Newer write was discarded silently.                   │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Solutions:                                                     │
│  1. Logical clocks (Lamport timestamps) — consistent ordering   │
│  2. Vector clocks — causality tracking per node                 │
│  3. Kafka offsets — total order within a partition              │
│  4. Database sequence (serial, BIGSERIAL) — monotonic per node  │
└─────────────────────────────────────────────────────────────────┘
```

---

## 2. Theory — DDIA Ch.9: Consistency & Consensus

### 2.1 Consistency Model Spectrum

```
┌─────────────────────────────────────────────────────────────────┐
│              Consistency Models — Strongest to Weakest          │
│                                                                 │
│  LINEARIZABILITY (strongest):                                   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Every operation appears atomic and instantaneous       │   │
│  │  Once a write completes, all reads see it               │   │
│  │  Single timeline of operations                          │   │
│  │                                                         │   │
│  │  WHO PROVIDES IT:                                       │   │
│  │  PostgreSQL primary (single node)                       │   │
│  │  etcd (via Raft consensus)                              │   │
│  │  Kafka (single partition, within ISR)                   │   │
│  │                                                         │   │
│  │  COST: All reads must go to single node (no load dist)  │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  SEQUENTIAL CONSISTENCY:                                        │
│  All nodes see operations in same order (but possibly delayed) │
│                                                                 │
│  CAUSAL CONSISTENCY:                                            │
│  Causally related ops seen in order; concurrent ops unordered  │
│                                                                 │
│  READ-YOUR-WRITES:                                              │
│  User sees own writes (even if others see old state)           │
│                                                                 │
│  MONOTONIC READS:                                               │
│  Once you see a value, you never see older values               │
│                                                                 │
│  EVENTUAL CONSISTENCY (weakest):                                │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  If no new writes, all replicas converge eventually     │   │
│  │  WHO PROVIDES IT: async PostgreSQL replica, Redis       │   │
│  │  BENEFIT: low latency, high availability                │   │
│  │  COST: stale reads, possible conflicts                  │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 Raft Consensus Algorithm

```
┌─────────────────────────────────────────────────────────────────┐
│                 Raft Leader Election Sequence                   │
│                                                                 │
│  Normal state (leader present):                                 │
│  Leader → heartbeat every 150ms → all followers                 │
│  Followers reset election timeout on each heartbeat             │
│  Election timeout: random 150ms–300ms per follower              │
│                                                                 │
│  Leader failure detection:                                      │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  T+0:   Leader crashes, stops sending heartbeats        │   │
│  │  T+150ms: First follower's timeout fires               │   │
│  │  T+151ms: Follower increments term, becomes CANDIDATE  │   │
│  │  T+152ms: Candidate sends RequestVote to all peers     │   │
│  │  T+153ms: Peers compare terms and log index            │   │
│  │           Grant vote if: candidate term ≥ own term     │   │
│  │                          candidate log ≥ own log length │   │
│  │  T+155ms: Candidate receives majority vote             │   │
│  │           Sends AppendEntries (heartbeat) as new leader│   │
│  │  T+156ms: All followers recognize new leader           │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Why random timeout?                                            │
│  If all followers had same timeout → all become candidates      │
│  simultaneously → vote split → no majority → election fails.   │
│  Random timeout (150–300ms) ensures one starts early → wins.  │
│                                                                 │
│  Log safety property:                                           │
│  Leader only elected if its log contains all committed entries │
│  → No committed entry is ever lost after election              │
└─────────────────────────────────────────────────────────────────┘
```

### 2.3 Why 2PC Fails — And Why Saga Replaces It

```
┌─────────────────────────────────────────────────────────────────┐
│                2PC (Two-Phase Commit) Failure                   │
│                                                                 │
│  Happy path:                                                    │
│  Coordinator → PREPARE → All participants respond YES           │
│  Coordinator → COMMIT  → All participants commit                │
│                                                                 │
│  Coordinator crash AFTER prepare, BEFORE commit:               │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Participants are BLOCKED — they said YES, hold locks   │   │
│  │  Cannot commit (no COMMIT from coordinator)             │   │
│  │  Cannot abort (another participant may have gotten COMMIT│   │
│  │  They MUST wait for coordinator to recover              │   │
│  │  In-doubt transactions hold resources indefinitely!     │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Result: 2PC is a BLOCKING protocol                            │
│  One dead coordinator blocks ALL participants                  │
│  Real-world: PostgreSQL PREPARED TRANSACTIONS can block for    │
│  hours until DBA manually resolves                             │
│                                                                 │
│  SAGA as an alternative:                                        │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Each step is a LOCAL transaction (committed immediately)│   │
│  │  On failure: compensating transactions undo prior steps │   │
│  │  No cross-service lock held                             │   │
│  │  Eventual consistency (saga completes asynchronously)   │   │
│  │                                                         │   │
│  │  Trade-off: intermediate states visible to other txns   │   │
│  │  Fix: guard against partial saga reads at app layer     │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Theory — DDIA Ch.7: 2PC vs Saga

### 3.1 Saga Patterns — Choreography vs Orchestration

```
┌──────────────────────────────────────────────────────────────────┐
│              Saga: Choreography vs Orchestration                 │
│                                                                  │
│  CHOREOGRAPHY (event-driven, decentralized):                     │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  OrderSvc → publishes "OrderCreated"                       │ │
│  │  PaymentSvc → listens, publishes "PaymentReserved"         │ │
│  │  InventorySvc → listens, publishes "InventoryReserved"     │ │
│  │  ShippingSvc → listens, publishes "OrderShipped"          │ │
│  │                                                            │ │
│  │  Pros: Loose coupling, each service owns its step          │ │
│  │  Cons: Hard to trace end-to-end, cyclic deps risk          │ │
│  │        No single place to see saga state                  │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  ORCHESTRATION (central coordinator):                            │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  SagaOrchestrator → calls PaymentSvc → waits for OK       │ │
│  │                   → calls InventorySvc → waits for OK     │ │
│  │                   → calls ShippingSvc → waits for OK      │ │
│  │  On failure: orchestrator calls compensating APIs          │ │
│  │                                                            │ │
│  │  Pros: Visible state machine, easy to monitor, trace       │ │
│  │  Cons: Orchestrator couples to all services                │ │
│  │        Single point of coupling (not failure — HA)        │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  RECOMMENDATION: Orchestration for complex flows (Capstone 3)   │
│  Reason: 7-step saga with compensations NEEDS central state     │
│  Tracing a choreography saga across 7 services is a nightmare   │
└──────────────────────────────────────────────────────────────────┘
```

---

## 4. Theory — CAP/PACELC Analysis

### 4.1 CAP Theorem

```
┌─────────────────────────────────────────────────────────────────┐
│              CAP Theorem — Network Partition is Mandatory       │
│                                                                 │
│  C = Consistency (every read returns latest write or error)     │
│  A = Availability (every request gets a response)               │
│  P = Partition tolerance (system works during network split)    │
│                                                                 │
│  Real systems always face network partitions (P is non-optional)│
│  → Choice is between C and A during a partition                 │
│                                                                 │
│  CP SYSTEMS (prefer consistency):                               │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  During partition: refuse requests if cannot ensure C   │   │
│  │  Examples: etcd, ZooKeeper, PostgreSQL (quorum mode)    │   │
│  │  Use for: distributed locks, leader election, ledger    │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  AP SYSTEMS (prefer availability):                              │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  During partition: return stale data rather than error  │   │
│  │  Examples: DNS, Cassandra, async Postgres replica        │   │
│  │  Use for: product catalog, user profiles, metrics       │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### 4.2 PACELC — The Partition-Free Trade-off

```
┌─────────────────────────────────────────────────────────────────┐
│         PACELC — extends CAP to include normal operation        │
│                                                                 │
│  If Partition (P):  choose A or C (same as CAP)                │
│  ELse (no partition): choose Latency (L) or Consistency (C)    │
│                                                                 │
│  Even without a partition, you can choose:                      │
│  - C (sync replication): adds replica RTT to every write       │
│  - L (async replication): lower latency, stale replica reads   │
│                                                                 │
│  Component CAP/PACELC table for your capstones:                 │
│  ┌─────────────────────┬──────┬────────────────────────────┐   │
│  │  Component          │  CAP │  Normal Operation          │   │
│  ├─────────────────────┼──────┼────────────────────────────┤   │
│  │  PG Primary (write) │  CP  │  EL: sync commit + lat     │   │
│  │  PG Async Replica   │  AP  │  EL: eventual, low latency │   │
│  │  PG Sync Replica    │  CP  │  EC: consistent, higher lat│   │
│  │  Kafka (acks=all)   │  CP  │  EC: wait for ISR          │   │
│  │  Kafka (acks=1)     │  AP  │  EL: low latency, risk loss│   │
│  │  Redis (standalone) │  AP  │  EL: no replication lag    │   │
│  │  Redis Sentinel     │  CP  │  EL: failover adds lat     │   │
│  │  etcd               │  CP  │  EC: Raft consensus        │   │
│  │  Elasticsearch      │  AP  │  EL: eventual indexing     │   │
│  │  ClickHouse         │  AP  │  EL: async materialized    │   │
│  └─────────────────────┴──────┴────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 5. Theory — Distributed Locks & Fencing Tokens

### 5.1 Why Naive Distributed Locks Fail

```
┌─────────────────────────────────────────────────────────────────┐
│              Distributed Lock — The GC Pause Problem            │
│                                                                 │
│  Client 1 acquires lock from Redis (TTL=30s):                   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  T+0s:  Client 1 gets lock, starts writing to storage   │   │
│  │  T+15s: Client 1 JVM GC pause begins                    │   │
│  │  T+30s: Lock TTL expires in Redis — lock released       │   │
│  │  T+31s: Client 2 acquires same lock, starts writing     │   │
│  │  T+45s: Client 1 GC pause ends, resumes writing!        │   │
│  │         TWO CLIENTS WRITING SIMULTANEOUSLY              │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  FENCING TOKEN solves this:                                     │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Lock server provides monotonically increasing token    │   │
│  │  Client 1 gets token=33, Client 2 gets token=34         │   │
│  │  Storage server rejects writes with token < last seen   │   │
│  │                                                         │   │
│  │  T+45s: Client 1 resumes with token=33                 │   │
│  │  Storage: "I already saw token=34, reject token=33"    │   │
│  │  Client 1's stale write is REJECTED ✅                 │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Fencing token implementations:                                 │
│  - etcd revision number (monotonically increasing)             │
│  - PostgreSQL advisory lock + sequence                         │
│  - Kafka offset (for stream processing coordination)           │
└─────────────────────────────────────────────────────────────────┘
```

---

## 6. Theory — Vector Clocks & Causality

### 6.1 Lamport Timestamps

```
┌─────────────────────────────────────────────────────────────────┐
│              Lamport Timestamps — Happens-Before                │
│                                                                 │
│  Rule: increment counter on every event; when sending a message,│
│  include counter; receiver takes max(local, received) + 1       │
│                                                                 │
│  Node A (Process A)       Node B (Process B)                    │
│  ────────────────          ────────────────                     │
│  T=1: a1 (local op)                                             │
│  T=2: a2 ──send──▶         T=3: b1 (receives, max(0,2)+1=3)   │
│  T=3: a3 (local)           T=4: b2 (local)                     │
│                             T=5: b3 ──send──▶                  │
│  T=6: a4 (receives, max(3,5)+1=6)                               │
│                                                                 │
│  a1 → a2 → a4: happens-before chain (causal)                   │
│  a3 vs b2: concurrent (neither caused the other)               │
│                                                                 │
│  LIMITATION: only partial order (concurrent events unordered)  │
│  SOLUTION: Vector clocks (one counter per process)             │
│                                                                 │
│  Kafka offset = Lamport timestamp per partition:                │
│  Offset 100 in partition 7 happened before offset 101          │
│  Offset 100 P7 vs offset 50 P3: concurrent (different partitions│
└─────────────────────────────────────────────────────────────────┘
```

---

## 7. Infrastructure — Phase 2 Lab Stack

### 7.1 Docker Compose — Toxiproxy + etcd + Redis Sentinel

```yaml
# C:\ddia-study\week5\docker\docker-compose.yml
version: '3.9'

networks:
  phase2-net:
    driver: bridge

services:

  # ─── Toxiproxy — network fault injection ─────────────────────
  toxiproxy:
    image: ghcr.io/shopify/toxiproxy:2.9.0
    container_name: toxiproxy
    networks: [phase2-net]
    ports:
      - "8474:8474"   # Toxiproxy control API
      - "5555:5555"   # PG proxy (configured via API)
      - "9093:9093"   # Kafka proxy
    command: >
      /go/bin/toxiproxy-server
      -host 0.0.0.0
      -port 8474

  # ─── etcd 3-node cluster for Raft observation ────────────────
  etcd1:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: phase2-etcd1
    networks: [phase2-net]
    environment:
      ETCD_NAME: etcd1
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd1:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd1:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_STATE: new
      ETCD_LOG_LEVEL: info
    ports:
      - "2379:2379"

  etcd2:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: phase2-etcd2
    networks: [phase2-net]
    environment:
      ETCD_NAME: etcd2
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd2:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd2:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_STATE: new

  etcd3:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: phase2-etcd3
    networks: [phase2-net]
    environment:
      ETCD_NAME: etcd3
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd3:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd3:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_STATE: new

  # ─── PostgreSQL for consistency experiments ──────────────────
  postgres:
    image: postgres:16
    container_name: phase2-postgres
    networks: [phase2-net]
    environment:
      POSTGRES_USER: ddia
      POSTGRES_PASSWORD: ddia_secret
      POSTGRES_DB: consistency_lab
    command: >
      postgres
        -c wal_level=logical
        -c shared_buffers=1GB
        -c work_mem=32MB
    ports:
      - "5432:5432"

  # ─── Redis (standalone for advisory lock demo) ───────────────
  redis:
    image: redis:7-alpine
    container_name: phase2-redis
    networks: [phase2-net]
    ports:
      - "6379:6379"
```

### 7.2 Toxiproxy Setup Script

```bash
# C:\ddia-study\week5\scripts\setup_toxiproxy.sh
# Initialize proxies via Toxiproxy REST API

# Create proxy for PostgreSQL
curl -X POST http://localhost:8474/proxies \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "pg-proxy",
    "listen": "0.0.0.0:5555",
    "upstream": "phase2-postgres:5432",
    "enabled": true
  }'

# Add 200ms latency to PG connection
curl -X POST http://localhost:8474/proxies/pg-proxy/toxics \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "pg-latency",
    "type": "latency",
    "attributes": {"latency": 200, "jitter": 50},
    "toxicity": 1.0
  }'

# Remove toxic
curl -X DELETE http://localhost:8474/proxies/pg-proxy/toxics/pg-latency

# Simulate 10% packet loss
curl -X POST http://localhost:8474/proxies/pg-proxy/toxics \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "pg-loss",
    "type": "bandwidth",
    "attributes": {"rate": 100},
    "toxicity": 0.1
  }'

# Complete connection timeout (simulate hard partition)
curl -X POST http://localhost:8474/proxies/pg-proxy/toxics \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "pg-timeout",
    "type": "timeout",
    "attributes": {"timeout": 0}
  }'

# Reset all toxics
curl -X DELETE http://localhost:8474/proxies/pg-proxy/toxics/pg-timeout
```

---

## 8. Practice Labs — Week 5

### Lab 5.1 — Network Fault Injection with Toxiproxy (Jun 14)

```bash
# ① Start stack
docker compose -f week5/docker/docker-compose.yml up -d

# ② Set up Toxiproxy proxies
bash week5/scripts/setup_toxiproxy.sh

# ③ Run Spring Boot app connecting through Toxiproxy proxy (port 5555)
# application-chaos.yml:
# spring.datasource.url: jdbc:postgresql://localhost:5555/consistency_lab

# ④ Run baseline latency test
k6 run week5/scripts/latency_baseline.js

# ⑤ Inject 200ms latency
curl -X POST http://localhost:8474/proxies/pg-proxy/toxics \
  -d '{"name":"latency","type":"latency","attributes":{"latency":200}}'

# ⑥ Re-run same test — observe p99 shift
k6 run week5/scripts/latency_baseline.js
# Expected: p99 jumps from <10ms to >210ms

# ⑦ Observe circuit breaker activation in Spring Boot logs
# Resilience4j config:
# resilience4j.circuitbreaker.instances.pg.slidingWindowSize=10
# resilience4j.circuitbreaker.instances.pg.failureRateThreshold=50
# resilience4j.circuitbreaker.instances.pg.waitDurationInOpenState=10s

# ⑧ Remove toxic, verify recovery
curl -X DELETE http://localhost:8474/proxies/pg-proxy/toxics/latency
```

### Lab 5.2 — Stale Read from Async Replica (Jun 16)

```sql
-- ① Connect to primary, start a write
docker exec -it pg-primary psql -U ddia -d consistency_lab

CREATE TABLE user_profiles (
    user_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(100),
    email VARCHAR(200),
    updated_at TIMESTAMPTZ DEFAULT now()
);
INSERT INTO user_profiles (name, email) VALUES ('Alice', 'alice@example.com');
SELECT user_id FROM user_profiles LIMIT 1;  -- note the UUID

-- ② Connect to async replica (replica2, port 5434)
docker exec -it pg-replica2 psql -U ddia -d consistency_lab

-- ③ On primary: update the profile (writes committed)
UPDATE user_profiles SET name = 'Alice Smith', updated_at = now()
WHERE name = 'Alice';

-- ④ IMMEDIATELY on replica: query the same row
SELECT name, updated_at FROM user_profiles;
-- You may see OLD value (Alice) — this is the stale read!

-- ⑤ Measure how long replica takes to catch up
-- Primary: record commit LSN
SELECT pg_current_wal_lsn() AS commit_lsn;

-- Wait loop on replica:
DO $$
DECLARE
    start_time TIMESTAMPTZ := now();
BEGIN
    LOOP
        EXIT WHEN (SELECT name FROM user_profiles WHERE name = 'Alice Smith') IS NOT NULL;
        PERFORM pg_sleep(0.01);  -- 10ms polling
    END LOOP;
    RAISE NOTICE 'Replica caught up in % ms',
        extract(milliseconds from (now() - start_time));
END $$;
```

### Lab 5.3 — Raft Leader Election in etcd (Jun 18)

```bash
# ① Observe current etcd leader
docker exec -it phase2-etcd1 \
  etcdctl --endpoints=http://etcd1:2379,http://etcd2:2379,http://etcd3:2379 \
  endpoint status --write-out=table

# Output shows which node is leader (isLeader=true)

# ② Write a key and verify quorum
docker exec -it phase2-etcd1 \
  etcdctl --endpoints=http://etcd1:2379 \
  put /ddia/leader-key "primary"

docker exec -it phase2-etcd2 \
  etcdctl --endpoints=http://etcd2:2379 \
  get /ddia/leader-key
# Should return "primary" — Raft replicated it

# ③ Kill the etcd leader
# First find which is leader from step ①
docker stop phase2-etcd1  # (if etcd1 was leader)

# ④ Observe election — watch on remaining nodes
docker exec -it phase2-etcd2 \
  etcdctl --endpoints=http://etcd2:2379 \
  watch --prefix /etcd.io/cluster/

# Within 300ms: new leader elected (Raft timeout)
docker exec -it phase2-etcd2 \
  etcdctl --endpoints=http://etcd2:2379,http://etcd3:2379 \
  endpoint status --write-out=table

# ⑤ Verify quorum still works (2/3 nodes = quorum)
docker exec -it phase2-etcd2 \
  etcdctl --endpoints=http://etcd2:2379 \
  put /ddia/test-key "quorum-works"

# ⑥ Restart etcd1 — it should rejoin as follower
docker start phase2-etcd1
docker exec -it phase2-etcd1 \
  etcdctl --endpoints=http://etcd1:2379,http://etcd2:2379,http://etcd3:2379 \
  endpoint status --write-out=table
```

### Lab 5.4 — Fencing Token Demo (Jun 20)

```java
// FencingTokenDemo.java — demonstrates why naive locks fail
@Component
public class FencingTokenDemo {

    private final JdbcTemplate jdbc;
    private final EtcdClient etcdClient;

    // Naive lock (WRONG — GC pause can break this)
    public void naiveLock(UUID resourceId) throws Exception {
        String lockKey = "/lock/" + resourceId;

        // Acquire lock with 30s TTL
        var lease = etcdClient.getLeaseClient().grant(30, TimeUnit.SECONDS).get();
        etcdClient.getKVClient().put(
            ByteSequence.from(lockKey, StandardCharsets.UTF_8),
            ByteSequence.from("locked", StandardCharsets.UTF_8),
            PutOption.newBuilder().withLeaseId(lease.getID()).build()
        ).get();

        // Simulate GC pause — lock may expire during this time
        Thread.sleep(35000);  // DANGEROUS: longer than TTL!

        // At this point: another client may have acquired the lock!
        // Writing here causes data corruption
        jdbc.update("UPDATE resources SET value = ? WHERE id = ?", "wrong", resourceId);
    }

    // Correct: fencing token from etcd revision
    public void fencedLock(UUID resourceId) throws Exception {
        String lockKey = "/fenced-lock/" + resourceId;

        var lease = etcdClient.getLeaseClient().grant(30, TimeUnit.SECONDS).get();
        var response = etcdClient.getKVClient().put(
            ByteSequence.from(lockKey, StandardCharsets.UTF_8),
            ByteSequence.from(String.valueOf(lease.getID()), StandardCharsets.UTF_8),
            PutOption.newBuilder().withLeaseId(lease.getID()).build()
        ).get();

        // Fencing token = etcd revision (monotonically increasing)
        long fencingToken = response.getHeader().getRevision();

        // Include fencing token in every write to storage
        int rowsAffected = jdbc.update("""
            UPDATE resources
            SET value = ?, last_fence_token = ?
            WHERE id = ?
              AND last_fence_token < ?   -- reject stale operations!
            """,
            "safe-value", fencingToken, resourceId, fencingToken
        );

        if (rowsAffected == 0) {
            throw new StaleLockException("Fencing token rejected — concurrent access detected");
        }
    }
}
```

---

## 9. Practice Labs — Week 6

### Lab 6.1 — 2PC Coordinator Crash Simulation (Jun 21)

```sql
-- Simulate 2PC with PostgreSQL PREPARED TRANSACTIONS
docker exec -it phase2-postgres psql -U ddia -d consistency_lab

-- Start transaction
BEGIN;
UPDATE accounts SET balance = balance - 100 WHERE account_id = '...'
-- Simulate 2PC PREPARE phase:
PREPARE TRANSACTION 'txn-order-payment-001';

-- At this point, coordinator "crashes" — do NOT COMMIT or ROLLBACK

-- In another session, observe blocked transaction:
SELECT * FROM pg_prepared_xacts;
-- Shows: txn-order-payment-001 prepared but not committed/rolled back

-- This row is stuck — other transactions cannot touch this row
-- Locks are held until DBA resolves:
ROLLBACK PREPARED 'txn-order-payment-001';  -- manual resolution
-- OR:
COMMIT PREPARED 'txn-order-payment-001';    -- if coordinator recovered
```

### Lab 6.2 — CAP/PACELC ADR Writing (Jun 23)

See ADR templates in Section 10 below. Write one ADR per major component in your architecture.

### Lab 6.3 — Vector Clock Simulation (Jun 25–27)

```python
# week6/scripts/vector_clock_sim.py
from dataclasses import dataclass, field
from typing import Dict, List
import copy

@dataclass
class VectorClock:
    node_id: str
    clock: Dict[str, int] = field(default_factory=dict)

    def tick(self):
        self.clock[self.node_id] = self.clock.get(self.node_id, 0) + 1

    def merge(self, other: 'VectorClock'):
        """On receive: merge clocks, taking max per node"""
        for node, ts in other.clock.items():
            self.clock[node] = max(self.clock.get(node, 0), ts)
        self.tick()

    def happens_before(self, other: 'VectorClock') -> bool:
        """A < B if every A[i] <= B[i] and at least one A[i] < B[i]"""
        all_nodes = set(self.clock.keys()) | set(other.clock.keys())
        return (
            all(self.clock.get(n, 0) <= other.clock.get(n, 0) for n in all_nodes)
            and any(self.clock.get(n, 0) < other.clock.get(n, 0) for n in all_nodes)
        )

    def concurrent(self, other: 'VectorClock') -> bool:
        return not self.happens_before(other) and not other.happens_before(self)

# Simulation
nodeA = VectorClock("A")
nodeB = VectorClock("B")
nodeC = VectorClock("C")

# A sends message to B
nodeA.tick()
event_a1 = copy.deepcopy(nodeA)
print(f"a1: {nodeA.clock}")  # {A:1}

nodeB.merge(nodeA)  # B receives from A
event_b1 = copy.deepcopy(nodeB)
print(f"b1: {nodeB.clock}")  # {A:1, B:1}

# C does something concurrently (no communication with B)
nodeC.tick()
event_c1 = copy.deepcopy(nodeC)
print(f"c1: {nodeC.clock}")  # {C:1}

# Check causality
print(f"a1 → b1: {event_a1.happens_before(event_b1)}")  # True (A caused B)
print(f"b1 concurrent c1: {event_b1.concurrent(event_c1)}")  # True (concurrent)

# Kafka analogy: offsets within a partition = Lamport timestamps
# Cross-partition events = concurrent (no causal guarantee)
```

---

## 10. ADR Templates

### ADR-001: PostgreSQL Primary Consistency Model

```markdown
# ADR-001: PostgreSQL Write Path — CP System with Linearizable Writes

## Status: Accepted

## Context
Capstone 1 (Financial Ledger) requires that balance reads after a write
never return stale data. Two concurrent debit requests on a $50 balance
must result in exactly the correct debits — no double-spend.

## Decision
- PostgreSQL primary is the sole write endpoint (via HAProxy port 5000)
- wal_level=logical, synchronous_commit=on
- Optimistic locking via version column for balance updates
- All balance reads routed to primary (not replica)

## CAP/PACELC Classification
- During partition (P): CP — primary refuses writes if cannot reach etcd quorum
- Normal operation (EL): EC — synchronous commit adds ~1-5ms latency per write

## Consequences
+ No double-spend possible (serialized via PostgreSQL row-level locking)
+ Zero data loss on Patroni failover (sync replica)
- Write latency includes Patroni leader key renewal overhead
- Cannot scale writes horizontally (single-primary constraint)

## Alternatives Rejected
- Async replica writes: stale balance reads, double-spend risk
- CockroachDB: adds distributed tx overhead, learning curve
```

---

## 11. Key Tradeoffs

**Timeout length is a reliability parameter.** Too short → false positives (GC pause triggers failover). Too long → slow failure detection. Use exponential backoff with jitter as the default pattern. Never use a fixed retry with no backoff — thundering herd destroys recovery.

**Saga eventual consistency vs 2PC atomicity.** 2PC provides atomicity but blocks on coordinator failure. Saga provides availability with compensating transactions at the cost of visible intermediate states. For Capstone 3 (commerce platform), saga is the correct choice — 7-step workflows must not block entire microservice graph on step failure.

**CAP applies at component level, not system level.** Your system is not "CP" or "AP" — different components make different choices. PostgreSQL primary (CP), async replica (AP), Redis cache (AP), etcd (CP). Mixing is correct — choose per component based on what data it holds and what consistency violation would cost.

**Raft leader election vs Paxos.** Raft is designed for understandability (Ongaro's thesis goal). Paxos is more theoretically general but harder to implement correctly. etcd uses Raft. Zookeeper uses ZAB (Zookeeper Atomic Broadcast — Paxos variant). For your purposes, understanding Raft is sufficient — the key insight (leader election requires quorum, leader has latest log) applies to both.

---

## 12. Weeks 5–6 Self-Assessment

1. Two clients try to write to the same etcd key simultaneously. One succeeds. Explain in terms of Raft consensus why only one can win.

2. Your PostgreSQL replica is 4s behind the primary during load. A user reads their own recent write from the replica and sees old data. Name this consistency violation. List two concrete fixes, with the trade-off of each.

3. Draw the 2PC timeline showing the coordinator crash scenario. Why is the "in-doubt" transaction impossible to resolve without external information? What does this mean for lock duration?

4. You need a distributed lock for a saga orchestrator step. Describe the fencing token mechanism and why it prevents the GC pause problem that breaks naive TTL-based locks.

5. Classify each component (PostgreSQL primary, Kafka with acks=all, async replica, Redis standalone) in PACELC terms. For each, state whether it prefers latency or consistency in normal operation.

6. Write a vector clock trace for three nodes where A sends to B, B sends to C, and independently C sends to A. Show which event pairs are causal and which are concurrent.

---

## 13. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.7 pp.354–363 | Atomic Commit and 2PC |
| Ch.8 pp.274–310 | Full distributed systems problems chapter |
| Ch.9 pp.321–373 | Linearizability, Raft, consensus in depth |

### Deep-Dive Resources

- **"In Search of an Understandable Consensus Algorithm" (Raft paper)** — Ongaro & Ousterhout, 2014 — the original Raft paper, highly readable
- **"The Part-Time Parliament" (Paxos paper)** — Lamport, 1998 — historical; read Raft first
- **Raft Visualization** — thesecretlivesofdata.com/raft — animated leader election + log replication
- **"PACELC: An Extension of the CAP Theorem"** — Daniel Abadi, IEEE Computer 2012
- **Toxiproxy Documentation** — github.com/Shopify/toxiproxy — all toxic types with examples
- **etcd Client Java** — github.com/etcd-io/jetcd — Java client for etcd operations
- **"Fencing Tokens"** — Martin Kleppmann (martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) — critique of Redlock, correct approach

### Tools for Phase 2

| Tool | Purpose |
|---|---|
| Toxiproxy | Network fault injection |
| `etcdctl` | etcd CLI — cluster status, key operations |
| Resilience4j | Circuit breaker, retry, bulkhead for Spring Boot |
| `tc netem` | Linux kernel network emulation (add in WSL2 for host-level faults) |

### Phase 3 Preview

Week 7 begins **Kafka Internals** — setting up a 5-broker KRaft cluster, inspecting `.log`, `.index`, `.timeindex` segment files, benchmarking producer throughput (target: 500K events/min), and implementing exactly-once semantics with transactional producer + consumer.
