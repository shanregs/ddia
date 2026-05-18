# Weeks 7–8 — Kafka Internals & Kafka Streams DSL

> **Phase 3 | Dates: Jun 28 – Jul 11 | Target: 500K events/min**
> **DDIA Ch.11 — Stream Processing | Udemy: Kafka Internals, Streams DSL, Exactly-Once**

---

## Table of Contents

1. [Theory — DDIA Ch.11: Stream Processing](#1-theory--stream-processing)
2. [Theory — Kafka Log Internals](#2-theory--kafka-log-internals)
3. [Theory — Producer Internals](#3-theory--producer-internals)
4. [Theory — Consumer Internals & Rebalancing](#4-theory--consumer-internals--rebalancing)
5. [Theory — Exactly-Once Semantics](#5-theory--exactly-once-semantics)
6. [Theory — Kafka Streams DSL](#6-theory--kafka-streams-dsl)
7. [Theory — Schema Registry & Avro](#7-theory--schema-registry--avro)
8. [Infrastructure — 5-Broker KRaft Cluster](#8-infrastructure--5-broker-kraft-cluster)
9. [Practice Labs — Week 7 (Kafka Internals)](#9-practice-labs--week-7)
10. [Practice Labs — Week 8 (Streams DSL)](#10-practice-labs--week-8)
11. [Spring Boot Integration](#11-spring-boot-integration)
12. [Key Tradeoffs](#12-key-tradeoffs)
13. [Weeks 7–8 Self-Assessment](#13-weeks-78-self-assessment)
14. [Further Reading & External References](#14-further-reading--external-references)

---

## 1. Theory — Stream Processing

### 1.1 Stream vs Batch — DDIA Ch.11 Framework

```
┌─────────────────────────────────────────────────────────────────┐
│              Stream vs Batch — Core Distinction                 │
│                                                                 │
│  BATCH (MapReduce, Spark):                                      │
│  Input: bounded dataset (yesterday's ledger CSV)                │
│  Output: complete result after full scan                        │
│  Latency: minutes to hours | Error: re-run entire job           │
│                                                                 │
│  STREAM (Kafka Streams, Flink):                                 │
│  Input: unbounded event log (transactions arriving NOW)         │
│  Output: continuously updated running result                    │
│  Latency: milliseconds | Error: replay from offset              │
│                                                                 │
│  EVENT TIME vs PROCESSING TIME:                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Event time:      when event OCCURRED (device clock)    │   │
│  │  Processing time: when Kafka Streams SEES the event     │   │
│  │                                                         │   │
│  │  Problem: mobile app offline 2h → events arrive late    │   │
│  │  with old timestamps → wrong window aggregation         │   │
│  │                                                         │   │
│  │  Watermark: "I've seen all events up to T−5min"         │   │
│  │  → Trigger window for [T−6min, T−1min] safely           │   │
│  │  Grace period: accept late data up to X minutes after   │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  DDIA's key insight: "Partitioned log = durable ordered         │
│  event stream. Consumer can replay from any offset.             │
│  This makes Kafka fundamentally different from queues."         │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 Kafka as a Durable Distributed Log

```
┌─────────────────────────────────────────────────────────────────┐
│        Topic: "transactions" — 48 partitions, RF=3, 5 brokers  │
│                                                                 │
│  Partition 0 → Leader: broker-1 | ISR: [1,2,3]                 │
│  [off:0][off:1][off:2]...[off:N]   ← immutable, append-only    │
│                                                                 │
│  Partition 1 → Leader: broker-2 | ISR: [2,3,4]                 │
│  [off:0][off:1]...[off:M]                                       │
│                                                                 │
│  Partition 47 → Leader: broker-5 | ISR: [5,1,2]                │
│  [off:0]...[off:K]                                              │
│                                                                 │
│  Properties:                                                    │
│  ├── Total order WITHIN a partition (by offset)                │
│  ├── NO ordering guarantee ACROSS partitions                   │
│  ├── Same message key → same partition (consistent routing)    │
│  ├── Consumer group: each partition → exactly one consumer     │
│  └── Replay: seek(partition, offset) → reprocess from any point│
│                                                                 │
│  Why 48 partitions for 5 brokers?                               │
│  48 / 5 ≈ 9-10 partitions per broker                           │
│  Allows up to 48 parallel consumer threads                      │
│  Headroom: add consumers without repartitioning                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## 2. Theory — Kafka Log Internals

### 2.1 Segment File Layout

```
┌─────────────────────────────────────────────────────────────────┐
│        Kafka Partition Directory on Disk                        │
│                                                                 │
│  /var/lib/kafka/data/transactions-0/                            │
│  ├── 00000000000000000000.log        ← record data (active seg) │
│  ├── 00000000000000000000.index      ← sparse offset→position   │
│  ├── 00000000000000000000.timeindex  ← timestamp→offset mapping │
│  ├── 00000000000001048576.log        ← sealed segment (1GB)     │
│  ├── 00000000000001048576.index                                 │
│  ├── 00000000000001048576.timeindex                             │
│  └── leader-epoch-checkpoint                                    │
│                                                                 │
│  .log file: RecordBatch format                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  RecordBatch header:                                    │   │
│  │    baseOffset: 0                                        │   │
│  │    magic: 2 (v2 format)                                 │   │
│  │    crc: checksum                                        │   │
│  │    compressionType: SNAPPY                              │   │
│  │    producerId: 123   ← idempotent/transactional         │   │
│  │    producerEpoch: 0                                     │   │
│  │    baseSequence: 0   ← dedup by (producerId, seq)      │   │
│  │  Records:                                               │   │
│  │    {offset:0, timestamp, key: "acct-42", value: Avro}  │   │
│  │    {offset:1, timestamp, key: "acct-17", value: Avro}  │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  .index: sparse binary-search index                             │
│    Entry(relOffset=0,    filePos=0)                             │
│    Entry(relOffset=1024, filePos=65536)                         │
│    → O(log n) lookup: "where in .log is offset X?"             │
│                                                                 │
│  Segment rolling triggers:                                      │
│    log.segment.bytes    = 1073741824  (1 GB)                   │
│    log.roll.ms          = 604800000   (7 days)                  │
│    Both defaults are correct for production                     │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 Log Compaction vs Time-Based Retention

```
┌──────────────────────────────────────────────────────────────────┐
│                  Retention Policies                              │
│                                                                  │
│  TIME-BASED RETENTION (cleanup.policy=delete):                   │
│  Delete entire segments older than retention.ms (default 7 days) │
│  All events in expired segment gone together                     │
│  Use for: transaction events, audit logs, click streams          │
│                                                                  │
│  LOG COMPACTION (cleanup.policy=compact):                        │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │  Before compaction:                                       │  │
│  │  [k:A,v:1][k:B,v:2][k:A,v:5][k:C,v:3][k:B,v:null]      │  │
│  │  ↑ old A          ↑ new A    ↑ old B   ↑ B deleted       │  │
│  │                                                           │  │
│  │  After compaction:                                        │  │
│  │  [k:A,v:5][k:C,v:3]                                      │  │
│  │  Only latest value per key survives                       │  │
│  │  Tombstone (null value) removes the key                   │  │
│  └───────────────────────────────────────────────────────────┘  │
│  Use for: KTable changelog topics, driver locations, config      │
│                                                                  │
│  On Kafka Streams startup → restore KTable by replaying         │
│  compacted changelog → rebuilds RocksDB state store             │
└──────────────────────────────────────────────────────────────────┘
```

### 2.3 ISR (In-Sync Replica) Internals

```
┌─────────────────────────────────────────────────────────────────┐
│               ISR — In-Sync Replica Set                         │
│                                                                 │
│  Topic partition: RF=3, min.insync.replicas=2                   │
│                                                                 │
│  Leader (broker-1):  offset 0→100 committed                     │
│  Follower-1 (br-2):  offset 0→100 ← IN ISR                    │
│  Follower-2 (br-3):  offset 0→95  ← IN ISR (within lag window) │
│  Follower-3 (br-4):  offset 0→60  ← OUT of ISR (too far behind)│
│                                                                 │
│  ISR criteria: replica.lag.time.max.ms (default 10s)           │
│  If follower hasn't fetched within 10s → removed from ISR      │
│                                                                 │
│  Producer acks=all:                                             │
│  → Wait for ALL ISR members to acknowledge                      │
│  → If ISR=[leader, follower-1, follower-2]: wait for 3        │
│  → If ISR shrinks to [leader]: min.insync.replicas=2 blocks!   │
│    ERROR: NotEnoughReplicasException                            │
│                                                                 │
│  JMX metric: kafka.server:ReplicaFetcherManager                 │
│  Grafana alert: ISR shrink rate > 0 → investigate immediately  │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Theory — Producer Internals

### 3.1 RecordAccumulator & Sender Thread

```
┌─────────────────────────────────────────────────────────────────┐
│             Kafka Producer Architecture                         │
│                                                                 │
│  Application Thread                                             │
│  producer.send(record)                                          │
│       │                                                         │
│       ▼                                                         │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Partitioner: murmur2(key) % numPartitions             │   │
│  │  (round-robin if no key — spreads load evenly)         │   │
│  └──────────────────────┬──────────────────────────────────┘   │
│                         │                                       │
│       ▼                                                         │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  RecordAccumulator   (deque per TopicPartition)         │   │
│  │  partition-0: [batch: rec,rec,rec...  64KB]             │   │
│  │  partition-7: [batch: rec,rec...      32KB partial]     │   │
│  │  buffer.memory = 64MB total — block if full             │   │
│  └──────────────────────┬──────────────────────────────────┘   │
│                         │ drain when:                           │
│                         │  batch.size (64KB) reached           │
│                         │  linger.ms (5ms) elapsed             │
│                         ▼                                       │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Sender Thread (I/O, runs independently)                │   │
│  │  Groups batches by broker leader                        │   │
│  │  Sends ProduceRequest (batches for multiple partitions) │   │
│  │  max.in.flight = 5 concurrent requests per connection   │   │
│  │  Handles retries + idempotent deduplication             │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Tuning for 500K events/min (≈ 8,333 msgs/sec):                │
│  batch.size         = 65536   (64KB)                           │
│  linger.ms          = 5       (5ms accumulation wait)          │
│  compression.type   = snappy  (30–50% compression)             │
│  buffer.memory      = 67108864 (64MB)                          │
│  max.in.flight      = 5       (per connection pipeline)        │
│  acks               = all     (durability with RF=3 ISR=2)     │
└─────────────────────────────────────────────────────────────────┘
```

---

## 4. Theory — Consumer Internals & Rebalancing

### 4.1 Poll Loop & Commit Semantics

```
┌─────────────────────────────────────────────────────────────────┐
│             Consumer Group Architecture                         │
│                                                                 │
│  Group: "fraud-detector" — 48 partitions, 6 consumers          │
│  Each consumer owns 8 partitions (48/6)                        │
│                                                                 │
│  Consumer poll loop:                                            │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  while (true) {                                         │   │
│  │    records = poll(Duration.ofMillis(100))               │   │
│  │    // Heartbeat sent INSIDE poll() automatically        │   │
│  │    process(records)                                     │   │
│  │    commitSync()   // blocks until broker ACKs           │   │
│  │    // OR:                                               │   │
│  │    commitAsync()  // fire-and-forget (faster)           │   │
│  │  }                                                      │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  At-least-once with manual commit:                              │
│  1. poll() → get records [offset 100..110]                      │
│  2. process records                                             │
│  3. commitSync() → "I'm done with 100..110"                    │
│  4. If crash between step 2 and 3: re-read 100..110 on restart │
│  → Consumer MUST be idempotent (handle duplicate processing)    │
│                                                                 │
│  Rebalancing types:                                             │
│  EAGER (old default): ALL consumers stop, ALL partitions        │
│  revoked, ALL reassigned → 100–500ms processing gap            │
│  COOPERATIVE: only CHANGED partition assignments move          │
│  → CooperativeStickyAssignor (Kafka 3.0+ default)              │
│  → Processing gap = zero for unchanged partitions              │
└─────────────────────────────────────────────────────────────────┘
```

---

## 5. Theory — Exactly-Once Semantics

### 5.1 Three Layers of EOS

```
┌──────────────────────────────────────────────────────────────────┐
│                Exactly-Once Semantics — Full Stack               │
│                                                                  │
│  LAYER 1: Idempotent Producer                                    │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  enable.idempotence=true                                   │ │
│  │  Producer assigned: PID (Producer ID) + epoch             │ │
│  │  Each batch has sequence number per (PID, partition)       │ │
│  │  Broker deduplicates: if seq already seen → skip          │ │
│  │  Scope: exactly-once within single producer session       │ │
│  │  max.in.flight.requests.per.connection MUST be ≤ 5        │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  LAYER 2: Transactional Producer                                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  transactional.id = "payment-producer-1" (unique per inst) │ │
│  │  Groups writes to MULTIPLE topics atomically               │ │
│  │  beginTransaction() → produce → sendOffsets → commit      │ │
│  │  Consumer: isolation.level=read_committed                  │ │
│  │  → Only sees committed batches (control markers checked)   │ │
│  │  Scope: atomic write across topics in one transaction      │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  LAYER 3: Kafka Streams EOS                                      │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  processing.guarantee=exactly_once_v2                      │ │
│  │  Atomic unit: consume input + produce output + commit offs  │ │
│  │                                                            │ │
│  │  Streams task per iteration:                               │ │
│  │  1. poll() records from input topic                        │ │
│  │  2. process() → transform records                          │ │
│  │  3. beginTransaction()                                     │ │
│  │  4. produce() to output topic (inside transaction)         │ │
│  │  5. sendOffsetsToTransaction() → input offsets IN txn     │ │
│  │  6. commitTransaction() → atomic                           │ │
│  │                                                            │ │
│  │  Crash at step 4: transaction aborted → replay from        │ │
│  │  last committed offset → no duplicate output              │ │
│  └────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

---

## 6. Theory — Kafka Streams DSL

### 6.1 Streams Topology — KStream, KTable, GlobalKTable

```
┌──────────────────────────────────────────────────────────────────┐
│             Kafka Streams Core Abstractions                      │
│                                                                  │
│  KStream<K,V>                                                    │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Unbounded sequence of events (one record = one event)     │ │
│  │  Every message processed independently                     │ │
│  │  Backed by: input topic (time-based or compacted)          │ │
│  │  Examples: transactions, location updates, clicks          │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  KTable<K,V>                                                     │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Changelog stream: LATEST value per key = current state    │ │
│  │  New message for key → overwrites previous value           │ │
│  │  Backed by: compacted topic + local RocksDB state store    │ │
│  │  Changelog replayed on restart → state restored            │ │
│  │  Examples: account balances, order status, user prefs      │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  GlobalKTable<K,V>                                               │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Like KTable but ALL partitions replicated to EVERY task   │ │
│  │  Enables foreign-key joins (join by any field, not just key)│ │
│  │  Trade-off: entire dataset in every task's memory/disk     │ │
│  │  Use for: small reference tables (drivers, products, rates) │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  State Store (RocksDB):                                          │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Per-task local storage for windowed aggregations          │ │
│  │  Backed by changelog topic (compacted) in Kafka            │ │
│  │  Crash recovery: rebuild from changelog topic              │ │
│  │  Time: proportional to store size / Kafka throughput       │ │
│  │  Inspect: ls /tmp/kafka-streams/<app-id>/state/            │ │
│  └────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

### 6.2 Window Types Compared

```
┌──────────────────────────────────────────────────────────────────┐
│              Window Types — Visual Comparison                    │
│                                                                  │
│  TUMBLING (non-overlapping, fixed):                              │
│  [─────1min─────][─────1min─────][─────1min─────]              │
│  Each event belongs to exactly ONE window                        │
│  Trigger: when window closes (+ grace period)                   │
│  Use: per-minute fraud count, per-hour revenue                  │
│                                                                  │
│  HOPPING (overlapping, fixed size + step):                       │
│  [───────5min────────]                                           │
│       [───────5min────────]   step = 30s                        │
│            [───────5min────────]                                 │
│  Event appears in multiple windows                              │
│  Use: rolling averages, sliding SLO measurements                │
│                                                                  │
│  SESSION (variable, inactivity gap):                             │
│  Events: [A─B─C] ─── 5min gap ─── [D─E]                        │
│  Sessions: [session1]             [session2]                     │
│  Gap timeout closes session, new event opens new one            │
│  Use: surge pricing per geo-area, user sessions                 │
│                                                                  │
│  SLIDING (per-event, exact overlap):                             │
│  For each event: window = [event_time - size, event_time]       │
│  Most expensive (state per event)                               │
│  Use: velocity checks ("spent > $500 in last 5 minutes?")       │
└──────────────────────────────────────────────────────────────────┘
```

### 6.3 Join Types — Full Matrix

```
┌──────────────────────────────────────────────────────────────────┐
│              Kafka Streams Join Semantics                        │
│                                                                  │
│  KStream ⋈ KStream  (windowed, both sides must have records)    │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Correlate order-created + payment-received in 5min window │ │
│  │  Both streams must be co-partitioned (same partition count, │ │
│  │  same key) — repartition automatically if needed           │ │
│  │                                                            │ │
│  │  orders.join(payments, joiner,                             │ │
│  │    JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)))│ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  KStream ⋈ KTable  (stream enriched with latest table value)    │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Each stream event joined with CURRENT table entry         │ │
│  │  Non-windowed: KTable holds current state                  │ │
│  │  Co-partitioned: stream and table MUST share same key      │ │
│  │  transactions.join(accountsKTable, (txn, acct) -> ...)    │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  KStream ⋈ GlobalKTable  (foreign key join, any key)            │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Join by any attribute (not just message key)              │ │
│  │  No repartitioning needed (GlobalKTable on ALL tasks)      │ │
│  │  KeyValueMapper: extract join key from stream record       │ │
│  │  rideRequests.join(driverGlobalKTable,                     │ │
│  │    (k, req) -> findNearestDriverKey(req.location),         │ │
│  │    (req, driver) -> new RideMatch(req, driver))           │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  KTable ⋈ KTable  (dual changelog merge)                        │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Both tables co-partitioned, joined by key                 │ │
│  │  Result updates whenever either table updates              │ │
│  │  Use: merge order state + payment state per order          │ │
│  └────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

---

## 7. Theory — Schema Registry & Avro

### 7.1 Why Avro over JSON

```
┌──────────────────────────────────────────────────────────────────┐
│                JSON vs Avro at Scale                             │
│                                                                  │
│  JSON:                                                           │
│  {"account_id":"abc","amount":1000,"currency":"INR","ts":123456}│
│  Wire size: ~70 bytes (includes field names in every message)   │
│  No schema enforcement: missing field? null? wrong type? silent │
│  At 500K events/min: 70B × 500K = 35 MB/min on wire            │
│                                                                  │
│  Avro:                                                           │
│  Wire format: [magic:1][schema_id:4][avro_bytes:N]              │
│  Schema stored ONCE in Schema Registry, referenced by ID        │
│  Payload contains only values (no field names)                  │
│  Wire size: ~20 bytes for same record (5 byte header + values)  │
│  At 500K events/min: 20B × 500K = 10 MB/min on wire (3.5× less)│
│                                                                  │
│  Schema evolution compatibility modes:                           │
│  ┌────────────────────┬────────────────────────────────────┐    │
│  │  BACKWARD          │  New schema reads old messages      │    │
│  │  (add opt fields)  │  Add field with default → safe      │    │
│  ├────────────────────┼────────────────────────────────────┤    │
│  │  FORWARD           │  Old schema reads new messages      │    │
│  │  (remove fields)   │  Remove field with default → safe   │    │
│  ├────────────────────┼────────────────────────────────────┤    │
│  │  FULL              │  Both backward AND forward          │    │
│  ├────────────────────┼────────────────────────────────────┤    │
│  │  FULL_TRANSITIVE   │  FULL across ALL previous versions  │    │
│  │                    │  Use this for Capstone 3            │    │
│  └────────────────────┴────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────┘
```

---

## 8. Infrastructure — 5-Broker KRaft Cluster

### 8.1 Docker Compose

**`C:\ddia-study\week7\docker\docker-compose.yml`:**

```yaml
version: '3.9'

networks:
  kafka-net:
    driver: bridge

volumes:
  kafka1_data: kafka2_data: kafka3_data: kafka4_data: kafka5_data:
  schema_registry_data: grafana_data: prometheus_data:

x-kafka-common: &kafka-common
  image: confluentinc/cp-kafka:7.6.0
  networks: [kafka-net]
  deploy:
    resources:
      limits:
        memory: 4G

services:

  kafka-1:
    <<: *kafka-common
    container_name: kafka-1
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-1:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
      KAFKA_LOG_RETENTION_MS: 604800000
      KAFKA_LOG_RETENTION_BYTES: 107374182400
      KAFKA_LOG_SEGMENT_BYTES: 1073741824
      KAFKA_COMPRESSION_TYPE: snappy
      KAFKA_NUM_IO_THREADS: 8
      KAFKA_NUM_NETWORK_THREADS: 8
      KAFKA_JMX_PORT: 9101
      KAFKA_JMX_HOSTNAME: kafka-1
    volumes:
      - kafka1_data:/var/lib/kafka/data
    ports:
      - "9092:9092"
      - "9101:9101"

  kafka-2:
    <<: *kafka-common
    container_name: kafka-2
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-2:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
      KAFKA_JMX_PORT: 9102
      KAFKA_JMX_HOSTNAME: kafka-2
    volumes: [kafka2_data:/var/lib/kafka/data]
    ports: ["9093:9092","9102:9102"]

  kafka-3:
    <<: *kafka-common
    container_name: kafka-3
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-3:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
      KAFKA_JMX_PORT: 9103
      KAFKA_JMX_HOSTNAME: kafka-3
    volumes: [kafka3_data:/var/lib/kafka/data]
    ports: ["9094:9092","9103:9103"]

  kafka-4:
    <<: *kafka-common
    container_name: kafka-4
    environment:
      KAFKA_NODE_ID: 4
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-4:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
      KAFKA_JMX_PORT: 9104
      KAFKA_JMX_HOSTNAME: kafka-4
    volumes: [kafka4_data:/var/lib/kafka/data]
    ports: ["9095:9092","9104:9104"]

  kafka-5:
    <<: *kafka-common
    container_name: kafka-5
    environment:
      KAFKA_NODE_ID: 5
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-5:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
      KAFKA_JMX_PORT: 9105
      KAFKA_JMX_HOSTNAME: kafka-5
    volumes: [kafka5_data:/var/lib/kafka/data]
    ports: ["9096:9092","9105:9105"]

  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.0
    container_name: schema-registry
    networks: [kafka-net]
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: 'kafka-1:9092,kafka-2:9092,kafka-3:9092'
      SCHEMA_REGISTRY_LISTENERS: 'http://0.0.0.0:8081'
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 3
    ports: ["8081:8081"]
    depends_on: [kafka-1,kafka-2,kafka-3]

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    networks: [kafka-net]
    environment:
      KAFKA_CLUSTERS_0_NAME: ddia-cluster
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka-1:9092,kafka-2:9092,kafka-3:9092,kafka-4:9092,kafka-5:9092
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
    ports: ["8080:8080"]
    deploy:
      resources:
        limits:
          memory: 512M

  prometheus:
    image: prom/prometheus:latest
    container_name: prometheus
    networks: [kafka-net]
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - prometheus_data:/prometheus
    ports: ["9090:9090"]

  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    networks: [kafka-net]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
    volumes: [grafana_data:/var/lib/grafana]
    ports: ["3000:3000"]
```

### 8.2 Cluster Topology Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│          5-Broker KRaft Kafka Cluster — Week 7 Stack             │
│                                                                  │
│  Spring Boot 3.5                                                 │
│  Producers (acks=all)      Consumers (isolation=read_committed)  │
│       │                              │                           │
│       ▼                              ▼                           │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │   HAProxy / DNS Round-Robin (bootstrap servers)          │   │
│  │   kafka-1:9092, kafka-2:9092, ... kafka-5:9092           │   │
│  └────┬──────────┬──────────┬──────────┬──────────┬─────────┘   │
│       │          │          │          │          │             │
│  ┌────▼──┐  ┌────▼──┐  ┌────▼──┐  ┌────▼──┐  ┌────▼──┐       │
│  │broker │  │broker │  │broker │  │broker │  │broker │       │
│  │  1    │  │  2    │  │  3    │  │  4    │  │  5    │       │
│  │:9092  │  │:9093  │  │:9094  │  │:9095  │  │:9096  │       │
│  │:9101  │  │:9102  │  │:9103  │  │:9104  │  │:9105  │       │
│  │(JMX)  │  │(JMX)  │  │(JMX)  │  │(JMX)  │  │(JMX)  │       │
│  └───────┘  └───────┘  └───────┘  └───────┘  └───────┘       │
│  Controller quorum: KRaft (no Zookeeper)                         │
│  RF=3, min.insync.replicas=2                                     │
│  48 partitions per topic                                         │
│                                                                  │
│  Supporting services:                                            │
│  schema-registry :8081   kafka-ui :8080                         │
│  prometheus :9090         grafana  :3000                         │
│                                                                  │
│  Memory budget (Docker):                                         │
│  5 × kafka (4GB) = 20GB                                          │
│  schema-registry: 1GB | kafka-ui: 512MB                         │
│  prometheus+grafana: 1.5GB | Total: ~23GB / 48GB WSL2           │
└──────────────────────────────────────────────────────────────────┘
```

---

## 9. Practice Labs — Week 7

### Lab 7.1 — Inspect Kafka Log Segments (Day 1 — Jun 28)

```bash
# ① Start cluster
cd C:\ddia-study\week7\docker && docker compose up -d
docker exec -it kafka-1 kafka-broker-api-versions \
  --bootstrap-server kafka-1:9092 | head -3

# ② Create transactions topic
docker exec -it kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --create --topic transactions \
  --partitions 48 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000 \
  --config compression.type=snappy

# ③ Produce 100K messages via kcat
seq 1 100000 | awk '{print "acct-" ($1 % 1000) ":" $1}' | \
  docker exec -i kafka-1 \
  kcat -P -b kafka-1:9092 -t transactions \
       -K : -X acks=all \
       -X linger.ms=5 -X batch.size=65536

# ④ Inspect segment files
docker exec -it kafka-1 bash
ls -lh /var/lib/kafka/data/transactions-0/
# Files: 00000000000000000000.log .index .timeindex

# Decode .log file (Kafka's pg_waldump equivalent)
kafka-run-class kafka.tools.DumpLogSegments \
  --files /var/lib/kafka/data/transactions-0/00000000000000000000.log \
  --print-data-log 2>/dev/null | head -40

# Decode .index file
kafka-run-class kafka.tools.DumpLogSegments \
  --files /var/lib/kafka/data/transactions-0/00000000000000000000.index \
  2>/dev/null | head -20

# ⑤ Verify ISR health
docker exec -it kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe --topic transactions | grep "Isr:"
# All partitions should have ISR size = 3

# ⑥ Kill broker-3, observe ISR shrink
docker stop kafka-3
docker exec -it kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe --topic transactions | grep "Isr:" | head -5
# ISR shrinks to 2 (min.insync.replicas=2 still met)

# Restart and verify ISR recovers
docker start kafka-3
sleep 30
docker exec -it kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe --topic transactions | grep "Isr:" | head -5
# ISR back to 3

# ⑦ Record results
echo "ISR recovery time after broker restart: $(date)" | \
  tee C:\ddia-study\week7\results\isr_recovery.txt
```

### Lab 7.2 — Producer Throughput Benchmark (Day 2 — Jun 30)

```bash
# ① Baseline: default producer config
docker exec -it kafka-1 \
  kafka-producer-perf-test \
  --topic transactions \
  --num-records 1000000 \
  --record-size 200 \
  --throughput -1 \
  --producer-props \
    bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
    acks=all \
    linger.ms=0 \
    batch.size=16384 \
    compression.type=none \
  2>&1 | tee /tmp/producer_baseline.txt

# ② Optimized: linger + batch + snappy
docker exec -it kafka-1 \
  kafka-producer-perf-test \
  --topic transactions \
  --num-records 1000000 \
  --record-size 200 \
  --throughput -1 \
  --producer-props \
    bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
    acks=all \
    linger.ms=5 \
    batch.size=65536 \
    compression.type=snappy \
    buffer.memory=67108864 \
    max.in.flight.requests.per.connection=5 \
  2>&1 | tee /tmp/producer_optimized.txt

docker cp kafka-1:/tmp/producer_baseline.txt  C:\ddia-study\week7\results\
docker cp kafka-1:/tmp/producer_optimized.txt C:\ddia-study\week7\results\

# Record and compare:
# Baseline:  ___ msgs/sec  ___ MB/sec
# Optimized: ___ msgs/sec  ___ MB/sec  (target: ≥ 8333 msgs/sec = 500K/min)
```

### Lab 7.3 — Consumer Group Rebalancing (Day 3 — Jul 2)

```bash
# ① Start consumer group with 6 consumers
for i in {1..6}; do
  docker exec -d kafka-1 bash -c "
    kafka-console-consumer \
      --bootstrap-server kafka-1:9092 \
      --topic transactions \
      --group fraud-detector \
      --property print.key=true \
      > /tmp/consumer-$i.log 2>&1
  "
done

# ② Check partition assignment
docker exec -it kafka-1 \
  kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe --group fraud-detector | head -20
# Each consumer should own ~8 partitions

# ③ Kill one consumer — observe rebalance
docker exec -it kafka-1 bash -c \
  "kill \$(ps aux | grep 'consumer-1' | grep -v grep | awk '{print \$2}')"

# Within 30s (session.timeout.ms): partitions redistributed
docker exec -it kafka-1 \
  kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe --group fraud-detector | head -15

# ④ Check consumer lag
docker exec -it kafka-1 \
  kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe --group fraud-detector | \
  awk '{sum+=$6} END {print "Total lag: " sum}'
```

### Lab 7.4 — Exactly-Once Semantics Verification (Day 4 — Jul 4)

```bash
# ① Create transactions topic with exactly-once semantic topic
docker exec -it kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --create --topic payments-eos \
  --partitions 24 --replication-factor 3

# ② Produce with transactional producer, crash mid-batch
# (done via Spring Boot app — see Spring Boot section below)
# Verify: consumer with read_committed sees NO partial batches

# ③ Count messages before and after crash
docker exec -it kafka-1 bash -c "
  kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list kafka-1:9092 \
    --topic payments-eos \
    --time -1 | \
  awk -F: '{sum+=\$3} END {print \"Total committed messages:\", sum}'
"
# Must be consistent with committed transactions only
```

---

## 10. Practice Labs — Week 8

### Lab 8.1 — All 3 Join Types (Day 1 — Jul 5)

```java
// FraudDetectionTopology.java — complete streams topology
@Configuration
public class FraudDetectionTopology {

    @Bean
    public KafkaStreams kafkaStreams() {
        StreamsBuilder builder = new StreamsBuilder();

        // ── JOIN 1: KStream ⋈ KStream (windowed) ──────────────────
        // Correlate order-created + payment-received within 5 minutes
        KStream<String, OrderEvent> orders =
            builder.stream("order-events", orderConsumed);
        KStream<String, PaymentEvent> payments =
            builder.stream("payment-events", paymentConsumed);

        orders.join(
            payments,
            (order, payment) -> new OrderPaymentMatch(order, payment),
            JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)),
            StreamJoined.with(Serdes.String(), orderSerde, paymentSerde)
        ).to("order-payment-matches");

        // ── JOIN 2: KStream ⋈ KTable (event enrichment) ───────────
        // Enrich every transaction with account owner details
        KTable<String, AccountInfo> accounts =
            builder.table("account-info",
                Consumed.with(Serdes.String(), accountSerde),
                Materialized.as("account-store"));

        KStream<String, TransactionEvent> transactions =
            builder.stream("transactions", txnConsumed);

        transactions.join(
            accounts,
            (txn, account) -> EnrichedTransaction.builder()
                .transaction(txn)
                .accountOwner(account.getOwnerName())
                .accountTier(account.getTier())
                .build()
        ).to("enriched-transactions");

        // ── JOIN 3: KStream ⋈ GlobalKTable (foreign-key) ──────────
        // Match ride request with nearest driver
        GlobalKTable<String, DriverLocation> drivers =
            builder.globalTable("driver-locations",
                Consumed.with(Serdes.String(), driverSerde),
                Materialized.as("driver-location-store"));

        KStream<String, RideRequest> rideRequests =
            builder.stream("ride-requests", rideConsumed);

        rideRequests.join(
            drivers,
            // KeyValueMapper: extract join key from ride request
            (riderId, request) -> findNearestDriverKey(request.getLocation()),
            // ValueJoiner: combine ride + driver
            (request, driver) -> new RideMatch(request, driver)
        ).to("ride-matches");

        // Print topology
        Topology topology = builder.build();
        System.out.println(topology.describe());

        Properties props = buildStreamsConfig();
        return new KafkaStreams(topology, props);
    }

    private Properties buildStreamsConfig() {
        Properties p = new Properties();
        p.put(APPLICATION_ID_CONFIG, "fraud-detection-v1");
        p.put(BOOTSTRAP_SERVERS_CONFIG,
            "kafka-1:9092,kafka-2:9092,kafka-3:9092");
        p.put(PROCESSING_GUARANTEE_CONFIG, EXACTLY_ONCE_V2);
        p.put(REPLICATION_FACTOR_CONFIG, 3);
        p.put(DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        p.put(NUM_STREAM_THREADS_CONFIG, 4);
        p.put(COMMIT_INTERVAL_MS_CONFIG, 100);
        p.put(CACHE_MAX_BYTES_BUFFERING_CONFIG, 10 * 1024 * 1024L);
        return p;
    }
}
```

### Lab 8.2 — Tumbling + Hopping Windows (Day 2 — Jul 7)

```java
// FraudWindowTopology.java
@Configuration
public class FraudWindowTopology {

    @Bean
    public KafkaStreams fraudWindowStreams() {
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, TransactionEvent> transactions =
            builder.stream("transactions",
                Consumed.with(Serdes.String(), txnSerde)
                        .withTimestampExtractor(
                            (rec, prev) -> ((TransactionEvent)rec.value())
                                .getEventTime().toEpochMilli()
                        ));

        // ── TUMBLING 1-MIN WINDOW: flag >10 transactions/account ──
        KTable<Windowed<String>, Long> txnPerMinute = transactions
            .groupByKey()
            .windowedBy(
                TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1))
            )
            .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>
                as("txn-count-per-minute")
                .withRetention(Duration.ofHours(1))
            );

        txnPerMinute.toStream()
            .filter((windowedKey, count) -> count > 10)
            .map((windowedKey, count) -> KeyValue.pair(
                windowedKey.key(),
                new FraudAlert(windowedKey.key(), count,
                    windowedKey.window().startTime())
            ))
            .to("fraud-alerts", Produced.with(Serdes.String(), fraudSerde));

        // ── HOPPING 5-MIN WINDOW: velocity amount check ────────────
        // 5-min window advancing every 30 seconds
        KTable<Windowed<String>, BigDecimal> rollingAmount = transactions
            .groupByKey()
            .windowedBy(
                TimeWindows.ofSizeAndGrace(
                    Duration.ofMinutes(5),
                    Duration.ofSeconds(30)  // grace for late arrivals
                ).advanceBy(Duration.ofSeconds(30))
            )
            .aggregate(
                BigDecimal::new,
                (key, txn, total) -> total.add(txn.getAmount()),
                Materialized.<String, BigDecimal, WindowStore<Bytes, byte[]>>
                    as("rolling-amount-store")
                    .withValueSerde(bigDecimalSerde)
            );

        rollingAmount.toStream()
            .filter((wKey, amount) ->
                amount.compareTo(new BigDecimal("50000")) > 0)
            .map((wKey, amount) -> KeyValue.pair(
                wKey.key(),
                new VelocityAlert(wKey.key(), amount)
            ))
            .to("velocity-alerts");

        // ── SESSION WINDOW: surge pricing per geo-hash ─────────────
        KStream<String, RideRequest> rideRequests =
            builder.stream("ride-requests", rideConsumed);

        rideRequests
            .selectKey((k, v) -> v.getGeoHashPrefix(5)) // ~5km area
            .groupByKey()
            .windowedBy(
                SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(5))
            )
            .count(Materialized.as("surge-demand-store"))
            .toStream()
            .filter((wKey, count) -> count > 50)
            .mapValues(count -> computeSurgeMultiplier(count))
            .to("surge-pricing-events");

        Properties props = buildStreamsConfig();
        props.put(APPLICATION_ID_CONFIG, "fraud-windows-v1");
        return new KafkaStreams(builder.build(), props);
    }

    private double computeSurgeMultiplier(long demandCount) {
        if (demandCount > 200) return 2.5;
        if (demandCount > 100) return 2.0;
        if (demandCount > 50)  return 1.5;
        return 1.0;
    }
}
```

### Lab 8.3 — RocksDB State Store Inspection (Day 3 — Jul 9)

```bash
# ① Inspect state store on disk while Streams app is running
ls -lh /tmp/kafka-streams/fraud-detection-v1/*/rocksdb/

# ② Crash the Streams app mid-window, verify state recovery
docker stop streams-app

# Check last committed offset before restart
docker exec -it kafka-1 kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe --group fraud-detection-v1

# Restart — Streams rebuilds from changelog topic
docker start streams-app

# Time how long state restoration takes
# Grafana metric: kafka.streams:restore-consumer:total-bytes-consumed-rate
# When drops to 0: restoration complete
```

### Lab 8.4 — 500K Events/Min Benchmark (Day 4 — Jul 11)

```bash
# Full pipeline: producer → Kafka → Streams → output topic
# Target: 500K events/min sustained for 5 minutes

# Producer throughput test
docker exec -it kafka-1 \
  kafka-producer-perf-test \
  --topic transactions \
  --num-records 2500000 \
  --record-size 200 \
  --throughput -1 \
  --producer-props \
    bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
    acks=all linger.ms=5 batch.size=65536 \
    compression.type=snappy \
  2>&1 | grep -E "records/sec|MB/sec"

# Consumer lag monitoring during benchmark
watch -n2 'docker exec kafka-1 kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe --group fraud-detection-v1 | \
  awk "{sum+=\$6} END {print \"Total lag:\", sum}"'

# Results template:
cat > C:\ddia-study\week8\results\phase3_benchmark.txt << 'EOF'
Phase 3 Kafka Benchmark — Jul 11 2025
======================================
Producer throughput:  ___ msgs/sec  (___ MB/sec)
Events/min:           ___ (target: 500K)
Consumer lag peak:    ___ msgs (target: < 2s lag)
Fraud alert latency:  ___ ms  (target: < 1s)
Streams EOS overhead: ___ % TPS reduction vs at-least-once
EOF
```

---

## 11. Spring Boot Integration

### 11.1 Producer Configuration

```java
// KafkaProducerConfig.java
@Configuration
public class KafkaProducerConfig {

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(BOOTSTRAP_SERVERS_CONFIG,
            "kafka-1:9092,kafka-2:9092,kafka-3:9092,kafka-4:9092,kafka-5:9092");

        // Durability
        props.put(ACKS_CONFIG, "all");
        props.put(RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ENABLE_IDEMPOTENCE_CONFIG, true);

        // Throughput tuning
        props.put(LINGER_MS_CONFIG, 5);
        props.put(BATCH_SIZE_CONFIG, 65536);
        props.put(COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(BUFFER_MEMORY_CONFIG, 67108864L);
        props.put(MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Transactions (exactly-once)
        props.put(TRANSACTIONAL_ID_CONFIG, "payment-producer-" +
            InetAddress.getLocalHost().getHostName());

        // Avro serialization
        props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(VALUE_SERIALIZER_CLASS_CONFIG,
            KafkaAvroSerializer.class);
        props.put("schema.registry.url", "http://schema-registry:8081");

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}

// TransactionalPaymentPublisher.java
@Service
@Slf4j
public class TransactionalPaymentPublisher {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    // Atomic: DB write + Kafka publish in same Spring transaction
    @Transactional("chainedTransactionManager")
    public void publishPayment(PaymentEvent event, OutboxEvent outbox) {
        // 1. Write to outbox (PostgreSQL transaction)
        outboxRepo.save(outbox);

        // 2. Publish to Kafka (Kafka transaction)
        kafkaTemplate.executeInTransaction(ops -> {
            ops.send("transactions",
                event.getAccountId().toString(),
                event);
            return true;
        });

        log.info("Payment published: txnId={}, accountId={}",
            event.getTransactionId(), event.getAccountId());
    }
}
```

### 11.2 Consumer Configuration — Exactly-Once

```java
// KafkaConsumerConfig.java
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(BOOTSTRAP_SERVERS_CONFIG,
            "kafka-1:9092,kafka-2:9092,kafka-3:9092");
        props.put(GROUP_ID_CONFIG, "fraud-detector");
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Exactly-once consumer side
        props.put(ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ENABLE_AUTO_COMMIT_CONFIG, false);

        // Cooperative rebalancing (Kafka 3.0+)
        props.put(PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
            List.of(CooperativeStickyAssignor.class));

        // Static membership (avoid rebalance on pod restart)
        props.put(GROUP_INSTANCE_ID_CONFIG,
            "consumer-" + InetAddress.getLocalHost().getHostName());
        props.put(SESSION_TIMEOUT_MS_CONFIG, 30000);

        // Throughput
        props.put(MAX_POLL_RECORDS_CONFIG, 500);
        props.put(FETCH_MIN_BYTES_CONFIG, 1024 * 64);
        props.put(FETCH_MAX_WAIT_MS_CONFIG, 500);

        // Avro deserialization
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG,
            KafkaAvroDeserializer.class);
        props.put("schema.registry.url", "http://schema-registry:8081");
        props.put("specific.avro.reader", true);

        return new DefaultKafkaConsumerFactory<>(props);
    }
}
```

---

## 12. Key Tradeoffs

**linger.ms=5 vs linger.ms=0.** linger.ms=0 sends every record immediately — lowest latency but worst throughput (one network round-trip per record). linger.ms=5 waits 5ms to accumulate a batch — 10× throughput improvement at the cost of 5ms added latency. For your fraud detection pipeline, 5ms is imperceptible. For interactive UIs, keep it at 0.

**acks=all vs acks=1.** acks=all requires all ISR members to acknowledge — strongest durability but highest latency. acks=1 requires only the leader — faster, but if leader crashes before follower replicates, you lose the message. For financial transactions (Capstone 1), always acks=all. For metrics and logs, acks=1 is acceptable.

**Exactly-once overhead.** EOS (processing.guarantee=exactly_once_v2) adds ~10–20% throughput overhead vs at-least-once. The overhead comes from: transactional commit markers added to every batch, and consumer having to skip aborted transactions. For a fraud detection pipeline processing 500K events/min, 20% overhead = 400K events/min actual throughput — still comfortably above target.

**KTable vs GlobalKTable for driver location.** KTable is partitioned (each Streams task holds a shard of all drivers). A ride request on task 0 can only join drivers in task 0's shard. GlobalKTable replicates all drivers to every task — correct foreign-key join, but doubles memory usage. For Capstone 2, driver location table is ~50K drivers × 50 bytes = 2.5MB — GlobalKTable is clearly the right choice.

**Session window gap for surge pricing.** A 5-minute session gap means: if no ride requests come in for 5 minutes in a geo area, the session closes and surge resets to 1.0×. Too short (30s) = surge fluctuates rapidly (bad UX). Too long (30min) = surge doesn't reset fast enough (overcharges). 5 minutes is the Uber-standard choice.

---

## 13. Weeks 7–8 Self-Assessment

1. A Kafka partition has 5 records in one RecordBatch. Producer crashes after the batch is sent to the leader but before all ISR followers acknowledge (acks=all). What happens to this batch? Does the producer retry? Can duplicates occur with idempotent producer enabled?

2. You have a KStream-KTable join where the KTable has 48 partitions and the KStream has 24 partitions. The join fails with a TopologyException. Why, and how do you fix it?

3. Explain the state recovery sequence when a Kafka Streams task crashes and restarts with `processing.guarantee=exactly_once_v2`. What topics are read? In what order? How long does it take if the state store is 500MB and Kafka throughput is 200MB/s?

4. Your tumbling 1-minute window fraud alert is firing 30 seconds late. The producer's event timestamps are correct but the consumer's processing time is used for windowing. What Streams configuration fixes this, and what trade-off does it introduce?

5. You need to join a stream of 100K events/sec with a reference table of 500K product records (total 5GB). Should you use KTable or GlobalKTable? Justify with memory and network implications.

6. Walk through the exactly-once transaction protocol for a Streams task that consumes from `transactions` and produces to `fraud-alerts`. At which point could a crash produce a duplicate without EOS? How does `exactly_once_v2` prevent it?

---

## 14. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.11 pp.440–479 | Full stream processing chapter |
| Ch.11 pp.446–450 | Partitioned logs — Kafka architecture |
| Ch.11 pp.464–476 | Stream processing uses, joins, windows |
| Ch.11 pp.476–479 | Fault tolerance in stream processing |

### Deep-Dive Resources

- **Kafka: The Definitive Guide (2nd ed.)** — Gwen Shapira et al. — Chapters 6, 7 (producers/consumers), 14 (Streams)
- **"Apache Kafka Source Code Walkthrough"** — github.com/a0x8o/kafka — annotated core classes
- **Confluent Schema Registry docs** — docs.confluent.io/platform/current/schema-registry — Avro evolution rules
- **"Kafka Streams in Action"** — Bill Bejeck — all window types with diagrams
- **"Exactly-once Semantics in Apache Kafka"** — Confluent blog — the original EOS design document
- **"KIP-447: Producer scalability for exactly once semantics"** — cwiki.apache.org — exactly_once_v2 rationale
- **Kafka Streams Developer Guide** — kafka.apache.org/documentation/streams — official topology DSL reference

### Tools for Phase 3

| Tool | Purpose | Command |
|---|---|---|
| `kcat` | Produce/consume raw, inspect offsets | `docker exec kafka-1 kcat -b kafka-1:9092 -L` |
| `kafka-dump-log.sh` | Decode segment files | Inside broker container |
| `kafka-producer-perf-test` | Throughput benchmark | Built into Kafka image |
| `kafka-consumer-groups` | Lag monitoring | `--describe --group <id>` |
| Kafka UI (Provectus) | Topic browser, consumer lag | `localhost:8080` |
| Schema Registry REST | Register/view schemas | `curl http://localhost:8081/subjects` |
| JMX Exporter + Grafana | ISR health, consumer lag charts | `localhost:3000` |

### Phase 4 Preview

Weeks 9–10 cover **CDC + Debezium + Schema Evolution**: deploying the Debezium PostgreSQL connector, observing WAL → Kafka event flow via `pgoutput` plugin, building the transactional outbox pattern (WAL-based, not polling), Avro schema evolution v1→v3 without consumer downtime, and an end-to-end CDC pipeline PostgreSQL → Kafka → Elasticsearch with `< 1s` delay under 10K writes/sec.
