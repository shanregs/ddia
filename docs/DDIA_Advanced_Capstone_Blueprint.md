# DDIA Advanced Capstone Master Blueprint
### *Senior-Grade Distributed Systems Engineering — Theory + Production-Simulation Practice*

---

# Purpose

This document is a complete, advanced blueprint for mastering:

- Designing Data-Intensive Applications (DDIA) — every chapter, deeply
- Distributed systems theory — CAP, PACELC, consensus, consistency models
- Database internals — WAL, MVCC, B-Trees, LSM Trees, vacuuming, query planning
- Kafka internals — ISR, log compaction, exactly-once semantics, Kafka Streams DSL, KTable joins
- PostgreSQL internals — buffer pool, VACUUM, autovacuum tuning, index types, planner
- CDC pipelines — Debezium, Kafka Connect, WAL-based capture, schema evolution
- Scalability engineering — sharding, partitioning, read replicas, hot-spot avoidance
- Reliability engineering — chaos engineering, bulkhead, circuit breaker, DLQ, idempotency
- CQRS, Saga, Event Sourcing, Transactional Outbox — production-grade patterns
- Observability — distributed tracing, structured logging, SLO-based alerting

This is not a tutorial. This is a **senior-level distributed systems engineering simulation**.

---

# What Was Wrong With The Original Blueprint

| Original Gap | What Was Missing | Fix in This Blueprint |
|---|---|---|
| TPS/QPS too small (500–2K TPS) | Not representative of real production load | 10K–100K TPS targets |
| 3 brokers, 6 partitions | Too small to observe real scaling behavior | 5-broker cluster, 24–48 partitions |
| No consensus engineering | Raft/Paxos entirely absent | Dedicated consensus lab |
| No chaos engineering tooling | Failure simulation was manual | Toxiproxy + Pumba + Chaos Mesh |
| Single Kafka cluster | No multi-region or DR scenario | Active-passive multi-region Kafka |
| Outbox but no schema evolution | Schema Registry absent | Avro + Schema Registry + compatibility modes |
| No SLO/SLA observability | Just "use Prometheus" | SLO dashboards, error budget tracking |
| No benchmark tooling | No quantified perf claims | pgbench, k6, kcat, Gatling |
| Small saga (3 steps) | Not representative of real workflows | 7-step sagas with complex compensations |
| No stream-table joins | Kafka Streams barely touched | Full KStream-KTable join labs |

---

# Overall Learning Architecture

| Phase | Duration | Focus | Output |
|---|---|---|---|
| Phase 1 | Weeks 1–4 | Database Internals Deep Dive | PostgreSQL internals lab |
| Phase 2 | Weeks 5–6 | Distributed Systems Theory | CAP/PACELC/consensus notes + simulations |
| Phase 3 | Weeks 7–8 | Kafka Internals + Streams | Kafka cluster + Streams DSL application |
| Phase 4 | Weeks 9–10 | CDC + Schema Evolution | Debezium + Avro + Schema Registry pipeline |
| Phase 5 | Weeks 11–12 | Advanced Capstone Projects | 4 production-grade capstone systems |

---

# SYSTEM-WIDE NON-FUNCTIONAL REQUIREMENTS

These apply to ALL capstone projects:

| Metric | Target |
|---|---|
| Write TPS | 10,000–50,000 |
| Read QPS | 50,000–100,000 |
| Kafka Event Throughput | 500K events/minute |
| p99 API Latency | < 50ms |
| p50 API Latency | < 10ms |
| Availability Target | 99.95% (4.38 hr/year downtime) |
| Replica Lag (steady state) | < 500ms |
| Replica Lag (burst) | < 3s |
| Kafka Consumer Lag | < 2s |
| Saga Completion Time | < 10s (happy path) |
| Chaos Recovery Time | < 30s |
| CDC Event Delay | < 1s |

---

# INFRASTRUCTURE TOPOLOGY (All Capstones Share This Base)

```text
┌──────────────────────────────────────────────────────────────────────────┐
│                         Load Balancer (HAProxy / Nginx)                  │
└───────────────┬──────────────────────────┬───────────────────────────────┘
                │                          │
     ┌──────────▼──────────┐   ┌──────────▼──────────┐
     │  API Gateway         │   │  gRPC Gateway        │
     │  (Kong / Traefik)    │   │  (Envoy Proxy)       │
     └──────────┬──────────┘   └──────────┬──────────┘
                │                          │
  ┌─────────────┼──────────────────────────┼──────────────────┐
  │             │    Microservices Layer    │                  │
  ▼             ▼                          ▼                  ▼
OrderSvc   PaymentSvc              InventorySvc          ShippingSvc
(PG)       (PG + Redis)            (PG + Redis)          (PG)
  │             │                          │                  │
  └─────────────┴──────────────────────────┴──────────────────┘
                                  │
                    ┌─────────────▼──────────────┐
                    │      Kafka Cluster          │
                    │  5 Brokers | RF=3 | 48 Part │
                    │  Schema Registry            │
                    │  Kafka Connect (Debezium)   │
                    └─────────────┬──────────────┘
                                  │
            ┌─────────────────────┼──────────────────────┐
            │                     │                      │
    ┌───────▼──────┐   ┌─────────▼──────┐   ┌──────────▼──────┐
    │ Analytics Svc│   │ Notification   │   │ Read Model Svc   │
    │ (ClickHouse) │   │ (Kafka + SES)  │   │ (ElasticSearch)  │
    └──────────────┘   └────────────────┘   └─────────────────┘

                PostgreSQL HA Cluster (Patroni)
              ┌────────────────────────────────┐
              │  Primary  │  Replica1  │  Replica2 │
              │  (Write)  │  (Read LB) │  (Read LB)│
              └────────────────────────────────┘

                    Observability Stack
              Prometheus → Grafana (SLO Dashboards)
              OpenTelemetry → Jaeger (Distributed Tracing)
              Loki (Log Aggregation)
              AlertManager (SLO breach alerts)

                    Chaos Engineering
              Toxiproxy (network faults)
              Pumba (container faults)
              Chaos Mesh (Kubernetes-grade scenarios)
```

---

# PHASE 1: DATABASE INTERNALS DEEP DIVE (Weeks 1–4)

## Theory Depth Required

Beyond what DDIA covers, you must understand:

### PostgreSQL Buffer Pool
- `shared_buffers` tuning (25–40% of RAM)
- `effective_cache_size` planner hints
- `work_mem` per-sort operation
- Buffer eviction policy (clock-sweep)
- Observing buffer hits via `pg_statio_user_tables`

### WAL Internals (Beyond the Book)
- WAL segment files (16MB default, how they roll)
- `wal_level = logical` vs `replica` vs `minimal`
- `synchronous_commit` tradeoffs (on/off/local/remote_write)
- LSN (Log Sequence Number) — read and interpret
- `pg_waldump` — decode WAL entries manually
- `archive_mode` + `archive_command` for PITR

### MVCC Internals
- xmin, xmax, ctid — understand every column in `pg_stat_activity`
- Table bloat from dead tuples
- VACUUM vs AUTOVACUUM — when each runs, how to tune
- `pg_stat_user_tables`: n_dead_tup, n_live_tup
- HOT (Heap Only Tuple) updates — when they happen
- Visibility map — frozen pages, all-visible flag

### Index Internals
- B-Tree: page splits, fill factor, bloat
- GIN: for JSONB and array containment
- BRIN: for time-series tables (block range index)
- Partial indexes: `WHERE status = 'PENDING'`
- Covering indexes: `INCLUDE` clause
- Index-only scans vs heap fetches
- `pg_index`, `pg_stat_user_indexes`

### Query Planner
- `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` — read every node
- Sequential scan vs index scan vs bitmap heap scan
- Nested loop vs hash join vs merge join — when each wins
- Statistics: `pg_statistic`, `n_distinct`, `most_common_vals`
- `ALTER TABLE ... ALTER COLUMN ... SET STATISTICS`
- Planner cost constants: `seq_page_cost`, `random_page_cost`

### Concurrency Deep Dive
- Lock types: `pg_locks` — RowShareLock vs RowExclusiveLock vs ShareLock
- Deadlock detection and resolution
- Advisory locks — for distributed coordination
- SELECT FOR UPDATE SKIP LOCKED — queue processing pattern
- Serialization failures — detect, retry

---

## Phase 1 Lab: PostgreSQL Internals Observatory

**Goal:** Build a local PostgreSQL lab that can observe and stress-test every internal mechanism.

**Setup:**
```bash
Docker Compose:
  - PostgreSQL 16 (Primary, wal_level=logical, synchronous_commit=on)
  - PostgreSQL 16 (Replica 1 — sync)
  - PostgreSQL 16 (Replica 2 — async)
  - pgBadger (log analysis)
  - pgAdmin
  - Prometheus + postgres_exporter
  - Grafana (PostgreSQL dashboard)
  - pgbench (load generation)
```

**Experiments to Run:**

| Experiment | Tool | What You Observe |
|---|---|---|
| WAL lag under load | pgbench -c 100 -T 300 | LSN gap between primary/replica |
| MVCC bloat | 10K updates no vacuum | n_dead_tup growth |
| VACUUM impact | Manual VACUUM VERBOSE | Dead tuple reclamation |
| Lock contention | Concurrent UPDATE same row | pg_locks deadlock |
| Index bloat | B-tree after 1M deletes | pg_relation_size comparison |
| Query plan shifts | ANALYZE on/off | Sequential vs index scan flip |
| Checkpoint pressure | checkpoint_completion_target | bgwriter stats |
| Autovacuum tuning | autovacuum_vacuum_cost_delay | Throughput vs bloat tradeoff |

---

# PHASE 2: DISTRIBUTED SYSTEMS THEORY LABS (Weeks 5–6)

## Theory Depth Required

### Consensus Algorithms
- Raft: leader election, log replication, log matching property, safety
- Paxos: prepare/promise/accept/commit rounds (understand conceptually)
- Why consensus is hard: split-brain, quorum requirements
- etcd internals (Raft-based KV store used by Kubernetes)

### Consistency Models (Full Spectrum)
```
Strict Consistency
    ↓
Linearizability (strongest practical)
    ↓
Sequential Consistency
    ↓
Causal Consistency
    ↓
Read Your Writes
    ↓
Monotonic Reads
    ↓
Eventual Consistency (weakest)
```

Understand which systems provide which:
- PostgreSQL synchronous replication → linearizable reads on primary
- PostgreSQL async replica → eventual consistency
- Kafka → at-least-once by default, exactly-once with transactions
- Redis → eventual (AP system)

### Vector Clocks & Causality
- Why wall clocks fail in distributed systems
- Lamport timestamps (happens-before)
- Vector clocks (causality tracking)
- How Kafka offsets encode partial order

### Two-Phase Commit (2PC) — Why It Fails
- The coordinator failure problem
- Blocking nature of 2PC
- Why Saga replaces 2PC in microservices

### Distributed Locks
- Redlock algorithm (and its problems)
- etcd-based distributed locks
- PostgreSQL advisory locks for coordination
- Fencing tokens — why they matter

---

## Phase 2 Lab: Consistency Simulation Platform

```bash
Docker Compose:
  - 3-node etcd cluster (observe Raft leader election)
  - Redis Sentinel (observe leader failover)
  - Toxiproxy (inject network partitions)
  - Custom test scripts (Python/Java) to observe consistency violations
```

**Experiments:**

| Scenario | Setup | What You Learn |
|---|---|---|
| Network partition | Toxiproxy cuts 1 of 3 nodes | Quorum behavior, majority vote |
| Stale reads | Read from async replica during lag | Eventual consistency visible |
| Leader election | Kill etcd leader | Raft election timeout, new leader |
| Fencing token demo | Two clients hold "lock" | Why naive locking fails |
| Clock skew | Manually offset container time | Why logical clocks matter |

---

# PHASE 3: KAFKA INTERNALS + STREAMS (Weeks 7–8)

## Theory Depth Required (Beyond the Beginner Course)

### Kafka Log Internals
- Segment files: `.log`, `.index`, `.timeindex` — read them
- Offset index: sparse binary search index
- Log compaction: how keys are retained, cleaner thread
- Log retention: size-based vs time-based
- `__consumer_offsets` topic internals
- `__transaction_state` topic (for exactly-once)

### Producer Internals
- `RecordAccumulator` — batching
- `Sender` thread — when batches are flushed
- `linger.ms` + `batch.size` tradeoff
- `acks=all` + `min.insync.replicas=2` — durability guarantee
- Idempotent producer — PID + sequence number
- Transactional producer — `beginTransaction()`, `commitTransaction()`

### Consumer Internals
- `poll()` loop — how it works
- Group coordinator + group rebalance protocol
- Static membership (`group.instance.id`) — avoid rebalances
- Cooperative rebalancing vs eager rebalancing
- Manual offset commit — `commitSync()` vs `commitAsync()`
- Seek — replay from specific offset
- Pause/Resume — backpressure implementation

### Kafka Streams DSL (Deep)
- `KStream` — unbounded event stream
- `KTable` — changelog stream (latest value per key)
- `GlobalKTable` — replicated across all tasks
- Joins: KStream-KStream (windowed), KStream-KTable (event enrichment), KTable-KTable
- `Tumbling`, `Hopping`, `Session` windows
- State stores: `RocksDB` (persistent) vs in-memory
- Exactly-once in Streams (`processing.guarantee=exactly_once_v2`)
- Punctuators — time-driven callbacks
- `topology.describe()` — understand your DAG

### Schema Registry (Avro)
- Why JSON fails at scale (no schema enforcement, large payloads)
- Avro schema structure: fields, types, defaults, aliases
- Compatibility modes: BACKWARD, FORWARD, FULL
- Schema evolution: adding optional fields, removing fields
- Wire format: magic byte + schema ID + Avro bytes

---

## Phase 3 Lab: Kafka Cluster + Streams Application

```bash
Docker Compose:
  - 5 Kafka Brokers (KRaft mode — no Zookeeper)
  - Schema Registry (Confluent)
  - Kafka Connect
  - Kafka UI (Provectus)
  - AKHQ
  - kcat (kafkacat) for raw inspection
  - Kafka Streams application (Java/Spring)
  - Prometheus JMX Exporter → Grafana
```

**Key Metrics to Instrument:**

| Metric | JMX Bean | Meaning |
|---|---|---|
| Consumer lag | kafka.consumer:records-lag-max | How far behind consumers are |
| Producer throughput | kafka.producer:record-send-rate | Events/sec |
| Replication lag | kafka.server:ReplicaFetcherManager | ISR health |
| Log flush latency | kafka.log:LogFlushStats | Disk I/O bound? |
| Request handler idle | kafka.server:KafkaRequestHandlerPool | Broker saturation |

---

# PHASE 4: CDC + SCHEMA EVOLUTION (Weeks 9–10)

## Theory Depth Required

### Debezium Internals
- PostgreSQL WAL → `pgoutput` plugin → Debezium connector
- Snapshot mode: `initial`, `never`, `when_needed`, `always`
- Heartbeat events — why they matter for WAL retention
- `publication` and `replication slot` — PostgreSQL side
- Exactly-once delivery with Kafka transactions
- Schema change events — DDL propagation
- Tombstone events — for log-compacted topics

### Kafka Connect Internals
- Source connector vs Sink connector
- Worker configuration: standalone vs distributed
- Task parallelism — `tasks.max`
- SMT (Single Message Transforms) — routing, filtering, masking
- Dead Letter Queue for sink errors
- `offsets.storage.topic`, `config.storage.topic`, `status.storage.topic`

### Outbox Pattern (Production-Grade)
- Why transactional outbox solves dual-write
- Outbox table schema with `status`, `retry_count`, `published_at`
- Debezium polling vs WAL-based capture tradeoff
- Idempotency in consumers (event ID deduplication)
- Outbox pruning strategy (TTL-based cleanup)

---

# CAPSTONE PROJECTS (ADVANCED)

---

# CAPSTONE 1 — HIGH-THROUGHPUT FINANCIAL LEDGER SYSTEM

## Why This Is Hard

Financial systems require:
- **Strict consistency** on balances (no double-spend)
- **Idempotency** on payments (retry-safe)
- **Auditability** (event-sourced ledger)
- **Sub-100ms p99 latency** at 20K TPS

## Architecture

```text
                          API Gateway (Kong)
                               │
            ┌──────────────────┼──────────────────┐
            │                  │                  │
     AccountSvc           TransactionSvc      LedgerSvc
     (Balance CRUD)       (Debit/Credit)      (Event Store)
            │                  │                  │
            └──────────────────┼──────────────────┘
                               │
                    ┌──────────▼──────────┐
                    │  PostgreSQL HA       │
                    │  Patroni Cluster     │
                    │  Primary + 2 Replicas│
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │  Outbox Table        │
                    │  (per-shard)         │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │  Debezium CDC        │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │  Kafka              │
                    │  5 brokers, 48 part │
                    │  RF=3, acks=all     │
                    │  Exactly-once       │
                    └──────────┬──────────┘
                               │
           ┌───────────────────┼───────────────────┐
           │                   │                   │
    FraudDetectionSvc    NotificationSvc      AnalyticsSvc
    (Kafka Streams)      (Templated emails)   (ClickHouse)
```

## Data Model

```sql
-- Accounts (sharded by account_id % 8 → 8 partitions)
CREATE TABLE accounts (
    account_id UUID PRIMARY KEY,
    owner_id UUID NOT NULL,
    currency VARCHAR(3) NOT NULL,
    balance NUMERIC(20, 6) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,  -- Optimistic lock
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY HASH(account_id);

-- Ledger entries (append-only, event-sourced)
CREATE TABLE ledger_entries (
    entry_id UUID PRIMARY KEY,
    account_id UUID NOT NULL,
    transaction_id UUID NOT NULL,
    entry_type VARCHAR(20) NOT NULL,  -- DEBIT | CREDIT
    amount NUMERIC(20, 6) NOT NULL,
    balance_after NUMERIC(20, 6) NOT NULL,
    idempotency_key UUID NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY RANGE(created_at);  -- Monthly partitions

-- Optimistic locking on balance update
UPDATE accounts
SET balance = balance - $1, version = version + 1
WHERE account_id = $2 AND version = $3 AND balance >= $1;
-- If 0 rows affected → version conflict → retry
```

## Kafka Streams: Real-Time Fraud Detection

```java
// Kafka Streams topology for fraud detection
KStream<String, TransactionEvent> transactions = builder.stream("transactions");

// Tumbling 1-minute window: flag accounts with > 10 transactions
KTable<Windowed<String>, Long> txCountPerMinute = transactions
    .groupByKey()
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
    .count(Materialized.as("tx-count-store"));

txCountPerMinute
    .toStream()
    .filter((key, count) -> count > 10)
    .map((key, count) -> KeyValue.pair(key.key(), new FraudAlert(key.key(), count)))
    .to("fraud-alerts");
```

## Performance Targets

| Metric | Target |
|---|---|
| Write TPS (transactions) | 20,000 |
| Read QPS (balance lookup) | 80,000 |
| p50 latency | < 5ms |
| p99 latency | < 40ms |
| p999 latency | < 100ms |
| Fraud detection delay | < 500ms |
| Event sourcing replay | 1M entries < 60s |
| Zero double-spend | Verified under concurrent load |

## Chaos Engineering Scenarios

| Scenario | Tool | Expected Behavior |
|---|---|---|
| Primary DB fail | Patroni switchover | < 10s failover, 0 data loss |
| Kafka broker fail (1 of 5) | `docker stop kafka-3` | ISR shrinks, no message loss |
| Consumer crash mid-saga | SIGKILL consumer | Re-reads from committed offset |
| Duplicate transaction request | Replay same idempotency_key | Returns same result, no double-debit |
| Network delay 500ms | Toxiproxy | Circuit breaker opens |
| Concurrent balance debit | 100 concurrent -$1 on $50 balance | Exactly 50 succeed, 50 fail |

---

# CAPSTONE 2 — REAL-TIME RIDE-SHARING PLATFORM (UBER-LIKE)

## Why This Is Hard

- **Geospatial queries** at scale (find nearest driver)
- **WebSocket connections** for real-time location updates
- **Stateful stream processing** (driver location state)
- **Hot partition problem** — popular city areas spike
- **10K+ location updates/second** from driver fleet

## Architecture

```text
Mobile Apps (Driver + Rider)
           │
    WebSocket Gateway
    (sticky sessions, Nginx + Redis pub/sub)
           │
    ┌──────┴───────┐
    │              │
LocationSvc    MatchingSvc
(Redis Geo)    (Kafka Streams)
    │              │
    ▼              ▼
Kafka (location-events, 48 partitions)
           │
    ┌──────┴──────────────────────────┐
    │             │                  │
RideStateSvc   SurgePricingSvc   AnalyticsSvc
(Saga mgr)     (KStream windows) (ClickHouse)
    │
PostgreSQL (ride history, Patroni HA)
    │
Debezium CDC → Kafka → ElasticSearch (search)
```

## Core Complexity: Driver Location State

```java
// KTable maintains latest driver location (global state)
GlobalKTable<String, DriverLocation> driverLocations = builder
    .globalTable("driver-locations",
        Materialized.<String, DriverLocation, KeyValueStore<Bytes, byte[]>>as("driver-location-store")
            .withValueSerde(driverLocationSerde));

// KStream of ride requests
KStream<String, RideRequest> rideRequests = builder.stream("ride-requests");

// Enrich ride request with nearest driver (KStream-GlobalKTable join)
KStream<String, RideMatch> matches = rideRequests.join(
    driverLocations,
    (riderId, request) -> findNearestDriverKey(request.getLocation()),
    (request, driver) -> new RideMatch(request, driver)
);
```

## Redis Geospatial for Driver Discovery

```redis
# Add driver location
GEOADD drivers:online <longitude> <latitude> <driver_id>

# Find nearest 10 drivers within 5km
GEORADIUS drivers:online <lng> <lat> 5 km ASC COUNT 10 WITHCOORD WITHDIST

# Driver location TTL (remove offline drivers)
EXPIRE drivers:online:<driver_id> 30
```

## Surge Pricing via Kafka Streams

```java
// Session window: demand spikes in 5-minute windows
KTable<Windowed<String>, Long> areaRideRequests = rideRequests
    .selectKey((k, v) -> v.getGeoHashPrefix(5))  // ~5km area
    .groupByKey()
    .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(5)))
    .count();

// If > 50 requests in window → surge 1.5x–2.5x
areaRideRequests.toStream()
    .filter((key, count) -> count > 50)
    .mapValues(count -> computeSurgeMultiplier(count))
    .to("surge-pricing-events");
```

## Performance Targets

| Metric | Target |
|---|---|
| Location updates/sec | 15,000 |
| Ride match latency | < 2s (p95) |
| Driver discovery latency | < 50ms |
| WebSocket connections | 50,000 concurrent |
| Surge pricing recalculation | < 5s |
| ClickHouse query (daily analytics) | < 3s |

## Geospatial Indexing (PostgreSQL)

```sql
-- PostGIS for historical ride data
CREATE EXTENSION postgis;

CREATE TABLE rides (
    ride_id UUID PRIMARY KEY,
    driver_id UUID NOT NULL,
    rider_id UUID NOT NULL,
    pickup_location GEOGRAPHY(POINT, 4326) NOT NULL,
    dropoff_location GEOGRAPHY(POINT, 4326) NOT NULL,
    surge_multiplier NUMERIC(4,2),
    status VARCHAR(30),
    started_at TIMESTAMPTZ,
    ended_at TIMESTAMPTZ
) PARTITION BY RANGE(started_at);

-- GIST index for geospatial queries
CREATE INDEX rides_pickup_gist ON rides USING GIST(pickup_location);

-- Find all rides in a bounding box
SELECT * FROM rides
WHERE ST_DWithin(pickup_location, ST_MakePoint(80.27, 13.08)::GEOGRAPHY, 1000);
```

---

# CAPSTONE 3 — MULTI-REGION EVENT-DRIVEN COMMERCE PLATFORM

## Why This Is Hard

- **Multi-region active-passive** with Kafka MirrorMaker 2
- **7-step distributed saga** with complex compensation
- **Cross-region CDC** — Debezium → MM2 → remote region consumers
- **Exactly-once** end-to-end (PostgreSQL Outbox → Kafka → DB write)
- **100K TPS peak** (sale events, flash sales)

## Architecture

```text
Region A (Primary)                  Region B (DR)
──────────────────                  ─────────────
API Gateway                         API Gateway
     │                                   │
Microservices                       Microservices (read-only during normal)
     │                                   │
PostgreSQL Primary                  PostgreSQL Replica (standby)
     │                                   │
Kafka Cluster A ←── MirrorMaker 2 ──→ Kafka Cluster B
     │
Debezium CDC
```

## The 7-Step Saga

```text
Step 1: Order Created (OrderSvc writes to DB + Outbox)
    ↓
Step 2: Payment Reserved (PaymentSvc debits hold)
    ↓
Step 3: Inventory Reserved (InventorySvc locks stock)
    ↓
Step 4: Fraud Check (FraudSvc async — approve/reject)
    ↓
Step 5: Warehouse Pick Task Created (WarehouseSvc)
    ↓
Step 6: Shipping Label Generated (ShippingSvc → courier API)
    ↓
Step 7: Order Confirmed (OrderSvc updates status → notification)

Compensation Chain (reverse order):
Step 7 fail → Step 6 cancel label
Step 6 fail → Step 5 cancel pick task
Step 5 fail → Step 4 N/A (already done)
Step 4 fail → Step 3 release inventory
Step 3 fail → Step 2 release payment hold
Step 2 fail → Step 1 cancel order
```

## Saga Orchestration (vs Choreography)

This capstone implements **both** and you compare them:

```text
CHOREOGRAPHY (event-driven, decoupled):
  Each service listens for events and emits next event.
  Problem: Hard to trace, risk of cyclic dependencies.

ORCHESTRATION (central coordinator):
  SagaOrchestrator service holds state machine.
  Calls each service step, handles timeouts, triggers compensation.
  Problem: Central point of coupling (but easier to observe).
```

## Schema Evolution Lab

```json
// v1 OrderCreated event
{
  "orderId": "uuid",
  "customerId": "uuid",
  "amount": 1200
}

// v2 OrderCreated event (backward compatible — new optional field)
{
  "orderId": "uuid",
  "customerId": "uuid",
  "amount": 1200,
  "currencyCode": "INR"   ← new field with default
}

// v3 OrderCreated event (forward compatible — removed deprecated field)
// Test: old consumers reading v3 messages must not break
```

Use Schema Registry with `FULL_TRANSITIVE` compatibility.

## Performance Targets

| Metric | Target |
|---|---|
| Peak write TPS (flash sale) | 50,000 |
| Saga completion (happy path) | < 8s |
| Saga compensation time | < 15s |
| Cross-region replication lag | < 5s |
| Exactly-once guarantee | Verified via idempotency keys |
| Event throughput (Kafka) | 500K events/min |
| DLQ poison message handling | < 60s to quarantine |

---

# CAPSTONE 4 — DISTRIBUTED TIME-SERIES ANALYTICS PLATFORM

## Why This Is Hard

- **Time-series data at scale** — IoT sensor ingestion (100K events/sec)
- **ClickHouse columnar storage** — OLAP queries on billions of rows
- **Kafka Streams aggregations** — sliding windows, hopping windows
- **Hot partition problem** — single device spamming one partition
- **Backfill problem** — historical data reprocessing with Kafka

## Use Case: Industrial IoT Monitoring Platform

```text
10,000 factory sensors → Kafka → Stream Processing → ClickHouse
                                    │
                              Alert Engine
                              (threshold breaches)
                                    │
                              Notification System
```

## Ingestion Pipeline

```text
MQTT Broker (IoT protocol)
      │
MQTT-Kafka Bridge
      │
Kafka (sensor-events, 48 partitions, keyed by device_id)
      │
Kafka Streams (windowed aggregations)
      │
ClickHouse (append-only, MergeTree engine)
      │
Grafana (ClickHouse plugin — time-series dashboards)
```

## ClickHouse Schema

```sql
-- Raw sensor data (append-only, sharded by device_id)
CREATE TABLE sensor_events (
    event_id UUID,
    device_id String,
    sensor_type LowCardinality(String),  -- temp, pressure, vibration
    value Float64,
    unit LowCardinality(String),
    timestamp DateTime64(3, 'UTC'),
    factory_id LowCardinality(String),
    line_id LowCardinality(String)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (device_id, timestamp)
TTL timestamp + INTERVAL 1 YEAR DELETE;

-- Pre-aggregated materialized view (1-minute averages)
CREATE MATERIALIZED VIEW sensor_1min_avg
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (device_id, ts)
AS SELECT
    device_id,
    toStartOfMinute(timestamp) as ts,
    avgState(value) as avg_value,
    maxState(value) as max_value,
    minState(value) as min_value
FROM sensor_events
GROUP BY device_id, ts;
```

## Kafka Streams: Anomaly Detection

```java
// Hopping window: 5-minute window, updated every 30 seconds
KStream<String, SensorEvent> sensorStream = builder.stream("sensor-events");

KTable<Windowed<String>, AggregatedReading> rollingStats = sensorStream
    .groupByKey()
    .windowedBy(SlidingWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)))
    .aggregate(
        AggregatedReading::new,
        (key, event, agg) -> agg.add(event),
        Materialized.as("sensor-stats-store")
    );

// Alert if value deviates > 3 standard deviations
rollingStats.toStream()
    .filter((key, agg) -> agg.isAnomaly(3.0))
    .to("anomaly-alerts");
```

## Hot Partition Mitigation

```text
Problem:
  Device D-001 sends 10,000 events/sec.
  All go to partition 7 (hash of D-001).
  Partition 7 consumer is overwhelmed.

Solution:
  Salted key: partition key = device_id + "_" + (eventCount % 4)
  4 sub-partitions per hot device.
  Merge in Kafka Streams before aggregation.
```

## Performance Targets

| Metric | Target |
|---|---|
| Ingestion rate | 100,000 events/sec |
| End-to-end latency (ingest → ClickHouse) | < 5s |
| Anomaly detection latency | < 10s |
| ClickHouse query (1 day, 10K devices) | < 2s |
| Kafka Streams state store recovery | < 30s |
| Backfill 30 days of data | < 2 hours |

---

# THEORY MASTERY CHECKLIST

## DDIA Chapter Coverage

| Chapter | Key Concepts | Mastered When You Can... |
|---|---|---|
| Ch 1 — Reliability, Scalability, Maintainability | 3 pillars framework | Define each in terms of your capstone systems |
| Ch 2 — Data Models | Relational, Document, Graph | Explain why PostgreSQL for ledger, why ElasticSearch for search |
| Ch 3 — Storage & Retrieval | B-Trees, LSM Trees, OLAP vs OLTP | Read B-tree pages in pg_relation_size, explain ClickHouse MergeTree |
| Ch 4 — Encoding | Avro, Protobuf, schema evolution | Implement Avro schema evolution with Registry |
| Ch 5 — Replication | Leader-follower, replication lag, read-your-writes | Set up Patroni, observe LSN gap |
| Ch 6 — Partitioning | Hash vs range, hot spots, secondary indexes | Implement hash partitioning, observe hot partitions in Kafka |
| Ch 7 — Transactions | ACID, isolation levels, MVCC, serializability | Demonstrate each isolation level with concurrent transactions |
| Ch 8 — Distributed System Problems | Clocks, partial failures, network unreliability | Inject faults with Toxiproxy, observe behavior |
| Ch 9 — Consistency & Consensus | Linearizability, Raft, ZAB, 2PC | Explain what Kafka ZAB (or KRaft) does during leader election |
| Ch 10 — Batch Processing | MapReduce, dataflow | Relate to ClickHouse materialized views |
| Ch 11 — Stream Processing | Kafka, stream joins, exactly-once | Implement every join type in Kafka Streams |
| Ch 12 — Future of Data Systems | Lambda, Kappa, unified processing | Argue which architecture fits each capstone |

## Kafka Mastery Checklist

- [ ] Configure exactly-once end-to-end (transactional producer + consumer)
- [ ] Implement all 3 Kafka Streams join types (KS-KS, KS-KT, KT-KT)
- [ ] Tune producer for throughput: `linger.ms`, `batch.size`, `compression.type`
- [ ] Tune consumer for throughput: `max.poll.records`, `fetch.min.bytes`
- [ ] Implement idempotent consumer (deduplication via event ID in DB)
- [ ] Debug consumer lag with JMX + Grafana
- [ ] Implement custom SMT (Single Message Transform) in Kafka Connect
- [ ] Schema evolution: add field (v1→v2), remove field (v2→v3), test backward compat
- [ ] Set up log compaction on a KTable topic, verify retention

## PostgreSQL Mastery Checklist

- [ ] Read WAL entries with `pg_waldump`
- [ ] Tune `autovacuum_vacuum_scale_factor` to prevent bloat
- [ ] Implement table partitioning + partition pruning
- [ ] Debug slow queries with `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`
- [ ] Implement SELECT FOR UPDATE SKIP LOCKED queue processor
- [ ] Set up Patroni HA, trigger manual switchover, verify 0 data loss
- [ ] Use `pg_stat_statements` to find top-10 slowest queries
- [ ] Implement advisory locks for distributed coordination

---

# BENCHMARK TOOLING GUIDE

## pgbench (PostgreSQL)
```bash
# Initialize 10M row dataset
pgbench -i -s 100 -U postgres mydb

# Run 20K TPS simulation (100 clients, 4 threads, 300 seconds)
pgbench -c 100 -j 4 -T 300 -r -U postgres mydb

# Custom script
pgbench -c 50 -j 4 -T 120 -f custom_txn.sql mydb
```

## k6 (API Load Testing)
```javascript
import http from 'k6/http';
import { check, sleep } from 'k6';

export let options = {
  stages: [
    { duration: '30s', target: 100 },   // ramp up
    { duration: '2m',  target: 1000 },  // sustained load
    { duration: '30s', target: 5000 },  // spike
    { duration: '1m',  target: 0 },     // ramp down
  ],
  thresholds: {
    http_req_p99: ['< 50'],   // p99 < 50ms
    http_req_failed: ['< 0.001'],  // < 0.1% error rate
  }
};
```

## kcat (Kafka inspection)
```bash
# Produce 100K messages at max speed
seq 1 100000 | kcat -P -b localhost:9092 -t test-topic

# Consume and measure throughput
kcat -C -b localhost:9092 -t test-topic -e -q | wc -l

# Inspect latest offset per partition
kcat -b localhost:9092 -L -t orders
```

## Toxiproxy (Network Fault Injection)
```bash
# Add 200ms latency to Kafka connection
toxiproxy-cli toxic add kafka-proxy --type latency --attribute latency=200

# Simulate 10% packet loss
toxiproxy-cli toxic add kafka-proxy --type bandwidth --attribute rate=100

# Cut connection entirely (partition simulation)
toxiproxy-cli toxic add kafka-proxy --type timeout --attribute timeout=0
```

---

# OBSERVABILITY REQUIREMENTS

## SLO Dashboard (Grafana)

For each capstone, implement SLO tracking:

| SLO | Measurement | Alert Threshold |
|---|---|---|
| API availability | (total - 5xx) / total | < 99.9% triggers alert |
| p99 latency | histogram_quantile(0.99) | > 50ms triggers alert |
| Kafka consumer lag | max(records_lag) | > 10,000 triggers alert |
| Error budget burn rate | 1h burn rate | > 5x triggers page |

## Distributed Tracing Requirements

Every request must have a trace spanning:
```
HTTP request → Service A → Kafka produce → [async]
                                              ↓
                                    Kafka consume → Service B → DB write
```

Use `trace_id` propagated through:
- HTTP headers (W3C `traceparent`)
- Kafka message headers
- PostgreSQL comments (`SET LOCAL application_name`)

---

# DOCKER COMPOSE BASE (All Projects)

```yaml
version: '3.9'
services:
  # PostgreSQL HA
  postgres-primary:
    image: postgres:16
    environment:
      POSTGRES_PASSWORD: secret
      POSTGRES_DB: platform
    command: >
      postgres
      -c wal_level=logical
      -c max_replication_slots=10
      -c max_wal_senders=10
      -c synchronous_commit=on
      -c shared_buffers=2GB
      -c effective_cache_size=6GB

  postgres-replica:
    image: postgres:16
    # streaming replication setup

  # Kafka KRaft (no Zookeeper)
  kafka-1: { image: confluentinc/cp-kafka:7.6.0, ... }
  kafka-2: { image: confluentinc/cp-kafka:7.6.0, ... }
  kafka-3: { image: confluentinc/cp-kafka:7.6.0, ... }
  kafka-4: { image: confluentinc/cp-kafka:7.6.0, ... }
  kafka-5: { image: confluentinc/cp-kafka:7.6.0, ... }

  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.0

  kafka-connect:
    image: debezium/connect:2.6
    # Debezium PostgreSQL connector

  # Observability
  prometheus:    { image: prom/prometheus:latest }
  grafana:       { image: grafana/grafana:latest }
  jaeger:        { image: jaegertracing/all-in-one:latest }
  loki:          { image: grafana/loki:latest }

  # Chaos
  toxiproxy:     { image: ghcr.io/shopify/toxiproxy:latest }

  # Analytics
  clickhouse:    { image: clickhouse/clickhouse-server:24 }
  redis:         { image: redis:7-alpine }
```

---

# FINAL ENGINEERING DELIVERABLES

## Per Capstone
- [ ] Architecture Decision Records (ADRs) — every non-obvious design choice
- [ ] CAP/PACELC analysis for every component
- [ ] Load test results (k6 reports, pgbench output) hitting TPS targets
- [ ] Chaos engineering runbook with observed recovery times
- [ ] SLO dashboard screenshot at steady-state load
- [ ] Distributed trace screenshot end-to-end
- [ ] Schema evolution demonstration (v1 → v3 without downtime)
- [ ] Kafka topic inspection (segments, offsets, ISR status)
- [ ] PostgreSQL internals evidence (WAL LSN, MVCC xmin/xmax, bloat stats)

## System-Wide
- [ ] Full infrastructure diagram (draw.io / Excalidraw)
- [ ] Runbook: how to bring system up from zero
- [ ] Runbook: how to trigger failover and verify recovery
- [ ] Runbook: how to replay events from specific Kafka offset
- [ ] Benchmark report: TPS/QPS targets vs achieved
