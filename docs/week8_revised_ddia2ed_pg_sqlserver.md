# Week 8 — Consistency, Consensus, ID Generators & Logical Clocks

> **Phase 2 | Dates: Jul 6–10 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.10 (REWRITTEN) — Linearizability · Causal Consistency · Raft · ID Generators · Logical Clocks (NEW)**
> **Engines: PostgreSQL 16 + etcd Raft (Mon–Thu) · SQL Server Sequences + ROWVERSION (Friday)**
> **Target: etcd leader election observed · Snowflake-style ID generator · CAP/PACELC ADR for all capstone components**

---

## C4 Architecture Diagrams
> 📄 **Colorful PDF:** `week8_c4_diagrams.pdf`

---

### Diagram 1 — Linearizability vs Causal Consistency

```
  DDIA Ch.10 p.402 — Linearizability ("the strongest consistency model")

  Linearizability: reads always return the latest written value.
  Operations appear to execute atomically at a single point in time.
  Any read that starts after a write completes MUST see that write.

  Example — linearizable:
  T=0: Alice writes X=1
  T=1: Bob reads X → must see 1 (not 0) ✅

  Example — NOT linearizable (typical async replica):
  T=0: Alice writes X=1 to primary
  T=1: Bob reads X from async replica → sees 0 ❌ (replica lag)

  When do you need linearizability?
  ├── Distributed locks (who holds the lock?)
  ├── Leader election (only one leader allowed)
  ├── Unique usernames (two users try to register "alice" simultaneously)
  └── Financial: balance reads after writes (Capstone 1)

  Causal Consistency (weaker, more available):
  ├── Preserve cause-and-effect ordering only
  ├── "If you see the answer, you must have seen the question"
  ├── Allows replicas to diverge on causally unrelated writes
  └── Used by: Kafka (within partition), eventual consistency systems

  CAP Theorem trade-off (DDIA Ch.10):
  ├── Consistency (linearizability) + Partition tolerance = CP
  ├── Availability + Partition tolerance = AP
  └── In practice: choose CP for financial systems, AP for social feeds
```

---

### Diagram 2 — ID Generators + Logical Clocks (NEW in DDIA 2nd Ed)

```
  DDIA Ch.10 NEW section — ID Generators and Logical Clocks

  Why not use wall-clock timestamps as IDs?
  ├── Clock skew: two nodes disagree on "now" by up to 50ms
  ├── NTP corrections can jump clock backwards
  ├── Two inserts at "same millisecond" get same ID ❌
  └── Covered in Week 7: never order events by wall clock

  OPTION 1: Database Sequence (BIGSERIAL / IDENTITY)
  ┌───────────────────────────────────────────────────────────────┐
  │  Single source of truth — DB assigns monotonic IDs           │
  │  Pros: simple, strictly monotonic, no conflicts              │
  │  Cons: single point of contention at high TPS               │
  │  Throughput: ~100K IDs/sec on PostgreSQL BIGSERIAL           │
  │  Use for: Capstone 1 ledger_entries (append-only, single DB) │
  └───────────────────────────────────────────────────────────────┘

  OPTION 2: Snowflake ID (Twitter, 2010)
  ┌───────────────────────────────────────────────────────────────┐
  │  64-bit integer = [timestamp 41b][node_id 10b][sequence 12b] │
  │  timestamp: milliseconds since epoch                          │
  │  node_id:   unique per generator instance (0-1023)           │
  │  sequence:  0-4095 per millisecond per node                  │
  │                                                              │
  │  Capacity: 4096 IDs/ms × 1024 nodes = 4M IDs/ms total       │
  │  Roughly monotonic: IDs increase with time (clock-skew caveat│
  │  Distributed: no coordination needed between nodes ✅         │
  │  Used by: Twitter, Discord, Instagram, LinkedIn              │
  │  Use for: Capstone 3 order_id (multi-region, no single DB)  │
  └───────────────────────────────────────────────────────────────┘

  OPTION 3: UUID v7 (time-ordered, 2022 RFC draft)
  ┌───────────────────────────────────────────────────────────────┐
  │  128-bit = [timestamp 48b][version 4b][random 76b]           │
  │  Sortable by time (unlike UUID v4 which is random)           │
  │  PostgreSQL 17: gen_random_uuid() still v4                   │
  │  Library: uuid_generate_v7() via extension                   │
  │  B-Tree index: time-ordered → less page splits than UUID v4  │
  └───────────────────────────────────────────────────────────────┘

  Lamport Timestamps:
  ├── Each node has a counter; increment on every event
  ├── When receiving a message: max(local, received) + 1
  ├── Guarantees: if A happened-before B, then L(A) < L(B)
  ├── Does NOT guarantee: if L(A) < L(B) then A happened-before B
  └── Use for: causally ordered event logs, Kafka consumer tracking
```

---

### Diagram 3 — Raft Consensus Deep Dive

```
  DDIA Ch.10 — Consensus: Raft Algorithm (used by etcd)

  Raft Node States:
  ┌────────────────────────────────────────────────────────────────┐
  │  FOLLOWER → (election timeout) → CANDIDATE → (quorum votes)   │
  │  LEADER → (heartbeat to followers every 150ms)                │
  │  If leader stops → election timeout fires → new CANDIDATE     │
  └────────────────────────────────────────────────────────────────┘

  Leader Election:
  1. Follower's election timeout fires (150-300ms random)
  2. Increment currentTerm → become Candidate
  3. Vote for self → send RequestVote to all other nodes
  4. If quorum votes received → become Leader
  5. Send AppendEntries (heartbeat) immediately to reset others' timers

  Log Replication:
  1. Client sends command to Leader
  2. Leader appends to local log (not yet committed)
  3. Leader sends AppendEntries to all Followers
  4. Quorum acknowledges → Leader commits → replies to client
  5. Leader notifies Followers of commit → they apply to state machine

  Safety guarantee: at most one leader per term (TLA+ invariant)
  Liveness guarantee: if quorum available → leader eventually elected

  etcd in your lab:
  ├── 3-node cluster (quorum = 2)
  ├── Tolerates: 1 node failure
  ├── election_timeout: 1000ms (default)
  ├── heartbeat_interval: 100ms (default)
  └── Patroni uses etcd leader key with TTL as distributed lock
```

---

### Diagram 4 — CAP / PACELC ADR for All Capstone Components

```
  DDIA Ch.10 — CAP Theorem + PACELC (more nuanced)

  CAP: during network Partition, choose Consistency or Availability
  PACELC: even without Partition, choose latency (L) or consistency (C)

  ┌─────────────────────────────┬──────┬──────┬─────────────────────────┐
  │  Component                  │  CAP │PACELC│  Justification          │
  ├─────────────────────────────┼──────┼──────┼─────────────────────────┤
  │  PostgreSQL (Patroni HA)    │  CP  │ PC   │  Ledger: 0 data loss    │
  │  pg-replica1 (sync)         │  CP  │ PC   │  Same data as primary   │
  │  pg-replica2 (async)        │  AP  │ EL   │  May be stale, readable │
  │  etcd (3-node Raft)         │  CP  │ PC   │  Leader election: must  │
  │                             │      │      │  be linearizable         │
  │  Kafka (RF=3 acks=all)      │  CP  │ PC   │  No message loss        │
  │  Kafka (RF=3 acks=1)        │  AP  │ EL   │  Lower latency, may lose│
  │  Redis (single node)        │  AP  │ EL   │  Cache: stale OK        │
  │  Schema Registry            │  CP  │ PC   │  Schema must be single  │
  │                             │      │      │  truth (FULL_TRANSITIVE) │
  │  Elasticsearch (1 node)     │  AP  │ EL   │  Search: stale OK       │
  │  Temporal workflow          │  CP  │ PC   │  Exactly-once exec      │
  │  ClickHouse (analytics)     │  AP  │ EL   │  Aggregate: stale fine  │
  └─────────────────────────────┴──────┴──────┴─────────────────────────┘

  Write your ADR for each capstone: "Component X is CP because..."
  This is the capstone deliverable for Week 8.
```

---

### Diagram 5 — PostgreSQL vs SQL Server Week 8

```
  ┌───────────────────────────────┬────────────────────────┬───────────────────────┐
  │  Concept                      │  PostgreSQL 16          │  SQL Server 2022      │
  ├───────────────────────────────┼────────────────────────┼───────────────────────┤
  │  Linearizable ID              │  BIGSERIAL (sequence)   │  IDENTITY (bigint)    │
  │  Snowflake-style ID           │  Custom function        │  Custom function      │
  │  UUID v4 (random)             │  gen_random_uuid()      │  NEWID()              │
  │  Sequential UUID              │  uuid-ossp v7 ext.      │  NEWSEQUENTIALID()    │
  │  Logical timestamp            │  pg_current_xact_id()  │  sys.fn_dblog LSN     │
  │  Row version / clock          │  xmin (32-bit txn ID)   │  ROWVERSION (8-byte)  │
  │  Consensus store              │  etcd (external Raft)   │  WSFC (OS-level)      │
  │  Leader election              │  Patroni via etcd       │  Always On AG WSFC    │
  │  Distributed lock             │  pg_advisory_lock +     │  sp_getapplock        │
  │                               │  etcd lease             │                       │
  │  Linearizable reads           │  SELECT from primary    │  Read from AG primary │
  │  Causal reads                 │  Read replica (lag)     │  Readable secondary   │
  │  Sequence performance         │  ~200K/s single seq     │  ~200K/s IDENTITY     │
  │  Week 8 SQL coverage          │  100%                   │  ~88% ✅              │
  └───────────────────────────────┴────────────────────────┴───────────────────────┘
```

---

## Table of Contents
1. [Weekly Schedule](#1-weekly-schedule)
2. [Monday — Linearizability + Causal Consistency (30m+30m)](#2-monday)
3. [Tuesday — Raft Deep Dive + etcd Lab (30m+30m)](#3-tuesday)
4. [Wednesday — ID Generators + Snowflake Lab (30m+30m)](#4-wednesday)
5. [Thursday — Full Lab: CAP/PACELC ADR + Phase 2 Review (60m)](#5-thursday)
6. [Friday — SQL Server Sequences + ROWVERSION (60m)](#6-friday)
7. [Key Tradeoffs](#7-key-tradeoffs)
8. [Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬───────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                      │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Monday  │  30m + 30m     │  Linearizability · causal consistency · CAP  │
│          │                │  Lab: read from replica after write to primary│
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Tuesday │  30m + 30m     │  Raft algorithm: leader election + log replic │
│          │                │  Lab: etcd leader kill + election timing      │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Wednesday│ 30m + 30m     │  ID generators: BIGSERIAL vs Snowflake vs UUID│
│           │               │  Lab: implement Snowflake ID generator in Java│
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Thursday│  60m lab       │  CAP/PACELC ADR for all 4 capstone components │
│          │                │  Phase 2 review + Phase 3 preview             │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Friday  │  60m SQL Server│  IDENTITY vs NEWSEQUENTIALID · ROWVERSION     │
│          │                │  Logical clocks · Sequence objects performance │
└──────────┴────────────────┴───────────────────────────────────────────────┘
```

---

## 2. Monday — Linearizability + Causal Consistency

### Lab (30 min) — Demonstrate Linearizability Violation on Async Replica

```sql
-- ① Write to primary (through HAProxy :5000)
-- Run against primary
UPDATE lab.accounts_sharded SET balance = 99999 WHERE account_id = 1;
SELECT pg_current_wal_lsn() AS written_at_lsn;

-- ② Immediately read from async replica (through HAProxy :5001)
-- Run against pg-replica2 (async)
SELECT balance FROM lab.accounts_sharded WHERE account_id = 1;
-- MAY see old value (replica lag) ← linearizability violation!

-- ③ Verify async replica lag
docker exec -it pg-primary psql -U ddia -d labdb -c "
SELECT application_name, sync_state, replay_lag
FROM pg_stat_replication ORDER BY application_name;"

-- ④ Read-your-own-writes fix: route reads to primary for 60s after write
-- Spring Boot DataSourceRouting:
-- if (lastWriteTime != null && Duration.between(lastWriteTime, now()).getSeconds() < 60)
--   return primaryDataSource;
-- else return replicaDataSource;
```

---

## 3. Tuesday — Raft Lab

```bash
# Watch Raft leader election in real time
# Monitor etcd cluster status every second
watch -n 1 'docker exec etcd1 etcdctl \
  --endpoints=http://etcd1:2379,http://etcd2:2379,http://etcd3:2379 \
  endpoint status --write-out=table 2>/dev/null'

# In a separate terminal: kill the current leader
docker stop etcd1

# Observe in watcher:
# T+0: etcd1 disappears from table
# T+1s: etcd2 or etcd3 becomes leader (election within 1-2 election timeouts)
# Raft guarantee: at most one leader per term ✅

# Restart etcd1 (rejoins as follower)
docker start etcd1

# Verify: Patroni unaffected (still 2-of-3 quorum maintained)
docker exec pg-primary patronictl -c /etc/patroni/config.yml list
```

---

## 4. Wednesday — ID Generators

### Lab (30 min) — Snowflake ID Generator

```java
// SnowflakeIdGenerator.java
public class SnowflakeIdGenerator {
    private static final long EPOCH     = 1609459200000L; // 2021-01-01
    private static final int  NODE_BITS = 10;
    private static final int  SEQ_BITS  = 12;
    private static final long MAX_NODE  = (1L << NODE_BITS) - 1; // 1023
    private static final long MAX_SEQ   = (1L << SEQ_BITS) - 1;  // 4095

    private final long nodeId;
    private long lastMs  = -1L;
    private long sequence = 0L;

    public SnowflakeIdGenerator(long nodeId) {
        if (nodeId > MAX_NODE || nodeId < 0)
            throw new IllegalArgumentException("nodeId must be 0-1023");
        this.nodeId = nodeId;
    }

    public synchronized long nextId() {
        long now = System.currentTimeMillis() - EPOCH;
        if (now == lastMs) {
            sequence = (sequence + 1) & MAX_SEQ;
            if (sequence == 0) now = waitNextMs(lastMs); // clock advance
        } else {
            sequence = 0;
        }
        lastMs = now;
        return (now << (NODE_BITS + SEQ_BITS))
             | (nodeId << SEQ_BITS)
             | sequence;
    }

    private long waitNextMs(long lastMs) {
        long ms = System.currentTimeMillis() - EPOCH;
        while (ms <= lastMs) ms = System.currentTimeMillis() - EPOCH;
        return ms;
    }
}

// Usage and verification:
SnowflakeIdGenerator gen = new SnowflakeIdGenerator(1);
List<Long> ids = IntStream.range(0, 100000)
    .mapToLong(i -> gen.nextId())
    .boxed().collect(Collectors.toList());

// Verify monotonically increasing
boolean monotonic = IntStream.range(1, ids.size())
    .allMatch(i -> ids.get(i) > ids.get(i-1));
System.out.println("Monotonic: " + monotonic);      // true ✅

// Verify unique
long distinct = ids.stream().distinct().count();
System.out.println("Unique:    " + (distinct == ids.size())); // true ✅

// Decode a Snowflake ID
long id = ids.get(0);
System.out.println("Timestamp: " + ((id >> 22) + EPOCH));
System.out.println("Node ID:   " + ((id >> 12) & MAX_NODE));
System.out.println("Sequence:  " + (id & MAX_SEQ));
```

---

## 5. Thursday — CAP/PACELC ADR + Phase 2 Review

```bash
# Write your ADR file
cat > C:\ddia-study\week8\adr\ADR-001-cap-pacelc.md << 'EOF'
# ADR-001: CAP and PACELC Classification for All System Components

## Decision
Classify every component by its consistency/availability trade-off
to inform: read routing, data loss tolerance, SLO design.

## Component Classifications

### PostgreSQL Primary (Patroni Leader)
- CAP: CP — during partition, primary stops accepting writes if quorum lost
- PACELC: PC — consistent reads, higher latency than async reads
- Justification: Capstone 1 financial ledger requires linearizability

### PostgreSQL Async Replica (pg-replica2)
- CAP: AP — readable during partition (may be stale)
- PACELC: EL — lower latency, eventual consistency
- Use case: analytics queries, reporting (stale reads acceptable)

### etcd (3-node Raft)
- CAP: CP — linearizable reads/writes, refuses writes without quorum
- Justification: leader election must be linearizable (TLA+ invariant)

### Kafka (RF=3, acks=all)
- CAP: CP — producer blocks until all ISR replicas acknowledge
- Justification: payment events must not be lost

### Redis (single node, Capstone 2 locations)
- CAP: AP — available, may lose in-flight data on crash
- Justification: driver locations are ephemeral, tolerate stale

### Temporal Workflow Engine
- CAP: CP — workflow history is linearizable (WAL-backed)
- Justification: exactly-once execution requires strong consistency

## Consequences
- All reads from Capstone 1 accounts: route to primary (CP)
- Analytics reads: route to async replica (AP, stale OK)
- Kafka consumer group coordination: requires CP (ZK/KRaft)
EOF

echo "ADR written"

# Phase 2 review: check all benchmarks achieved
docker exec -it pg-primary psql -U ddia -d labdb -c "
SELECT
  'accounts_sharded' AS table_name,
  count(*) AS total_rows,
  count(DISTINCT tableoid::regclass) AS shards
FROM lab.accounts_sharded;
"

# Verify Patroni cluster still healthy
docker exec pg-primary patronictl -c /etc/patroni/config.yml list
```

---

## 6. Friday — SQL Server Sequences + ROWVERSION

```sql
USE ddia_lab; GO

-- ① IDENTITY vs Sequence Object vs NEWSEQUENTIALID
-- IDENTITY: per-table, no sharing
CREATE TABLE dbo.orders_identity (
    order_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    amount   DECIMAL(12,2) NOT NULL
);

-- Sequence: shared across tables (useful for Snowflake-like IDs)
CREATE SEQUENCE dbo.global_id_seq
    AS BIGINT
    START WITH 1
    INCREMENT BY 1
    NO CYCLE
    CACHE 100; -- Cache 100 values in memory (= PostgreSQL CACHE option)
GO

SELECT NEXT VALUE FOR dbo.global_id_seq; -- Atomically get next ID
GO

-- ② NEWSEQUENTIALID() — time-ordered UUID (= PostgreSQL uuid_generate_v7())
CREATE TABLE dbo.events_uuid (
    event_id   UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWSEQUENTIALID(),
    event_type VARCHAR(50) NOT NULL
);
INSERT INTO dbo.events_uuid (event_type) VALUES ('OrderCreated'),('PaymentDebited');
SELECT * FROM dbo.events_uuid ORDER BY event_id;
-- event_ids are sortable by time (unlike NEWID() which is random)

-- ③ ROWVERSION — logical timestamp / row version vector
CREATE TABLE dbo.accounts_versioned (
    account_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    balance    DECIMAL(20,6) NOT NULL DEFAULT 0,
    row_ver    ROWVERSION     NOT NULL  -- auto-updated on every change
);
INSERT INTO dbo.accounts_versioned (balance) VALUES (1000.00);

-- Read and store current version
DECLARE @v ROWVERSION;
SELECT @v = row_ver FROM dbo.accounts_versioned WHERE account_id = 1;

-- Optimistic update: only succeeds if no concurrent modification
UPDATE dbo.accounts_versioned
SET balance = balance - 100
WHERE account_id = 1 AND row_ver = @v;
-- 0 rows = someone else modified it → @Retryable equivalent

-- ④ Sequence performance test (= pgbench on BIGSERIAL)
DECLARE @start DATETIME2 = SYSDATETIME();
DECLARE @i INT = 0;
WHILE @i < 100000 BEGIN
    INSERT INTO dbo.events_uuid (event_type)
    VALUES ('test');
    SET @i = @i + 1;
END
SELECT DATEDIFF(MILLISECOND, @start, SYSDATETIME()) AS ms_for_100k_inserts;
GO
-- Compare with PostgreSQL BIGSERIAL performance from Thursday

-- ⑤ Logical clock via @@DBTS (= pg_current_xact_id() for ordering)
SELECT @@DBTS AS current_db_timestamp; -- database-wide monotonic timestamp
-- Increases with every committed transaction that touches a ROWVERSION column
-- Use for: "give me all changes since version X" queries
SELECT * FROM dbo.accounts_versioned
WHERE row_ver > @last_known_version; -- efficient incremental sync ✅
GO
```

---

## 7. Key Tradeoffs

**Linearizability is expensive — use it only where required.** Reading from the PostgreSQL primary on every request guarantees linearizability but caps your read throughput at primary capacity. Reading from an async replica is eventually consistent but scales read QPS to 80K+. Make the choice explicit per query: account balance reads → primary; historical report reads → replica.

**Snowflake IDs trade clock skew risk for distributed ID generation.** BIGSERIAL is strictly monotonic but requires a single database sequence — at 20K inserts/second, sequence allocation becomes a bottleneck. Snowflake IDs are distributed (no coordination) but assume clock skew < sequence rollover window. For Capstone 1 (single-region, single DB), BIGSERIAL is correct. For Capstone 3 (multi-region), Snowflake is correct.

**Raft quorum = N/2 + 1 — this determines your fault tolerance.** 3-node etcd: quorum=2, tolerates 1 failure. 5-node: quorum=3, tolerates 2 failures. The additional fault tolerance of 5 nodes comes at the cost of each write requiring 3 acknowledgements instead of 2 (50% more network traffic for writes). For Patroni: 3-node etcd cluster is the minimum for production HA.

**CAP/PACELC classification should be documented per component, not per system.** A single distributed system can have components at different points on the CAP/PACELC spectrum. PostgreSQL primary = CP. Async replica = AP. Redis cache = AP. Kafka (acks=all) = CP. Making this explicit prevents engineers from accidentally reading stale data where consistency is required.

---

## 8. Self-Assessment

1. Explain linearizability using a concrete example with a primary and async replica. What query pattern violates linearizability? How does the "read-your-own-writes" routing fix it?

2. Walk through Raft leader election step by step: what triggers it, how votes work, what prevents two leaders from being elected in the same term, and what guarantees at most one leader?

3. Decode this Snowflake ID: `7,941,429,385,216,000,001`. Given EPOCH=2021-01-01, NODE_BITS=10, SEQ_BITS=12. What timestamp does it encode? What node generated it? What was the sequence number?

4. Your Capstone 3 order service runs in two regions. Each region has its own Snowflake ID generator (node_id differs). Can two orders from different regions get the same ID? Why or why not?

5. Write the CAP/PACELC classification for Kafka with `acks=1` vs `acks=all`. What are the consequences of choosing acks=1 for a financial payment event topic?

---

## 9. Further Reading

| Pages | Topic |
|---|---|
| Ch.10 pp.398–430 | Consistency & Consensus (rewritten) |
| Ch.10 pp.402–415 | Linearizability |
| Ch.10 pp.430–460 | Distributed transactions, consensus algorithms |
| Ch.10 NEW pp.xxx | ID Generators + Logical Clocks |

- [Raft Paper](https://raft.github.io/raft.pdf) — "In Search of an Understandable Consensus Algorithm"
- [etcd documentation](https://etcd.io/docs/) — Raft implementation, cluster sizing, tuning
- [Snowflake ID](https://en.wikipedia.org/wiki/Snowflake_ID) — Twitter/Discord/Instagram usage
- [PostgreSQL Sequences](https://www.postgresql.org/docs/16/functions-sequence.html) — CACHE, CYCLE, performance
- [PACELC theorem](https://en.wikipedia.org/wiki/PACELC_theorem) — beyond CAP

**Next Week Preview:** Week 9 — Phase 3 begins. DDIA Ch.11 Batch Processing (rewritten): Object Stores (S3), DataFrames (Arrow/Pandas), ML training data pipelines. Setting up 5-broker KRaft Kafka cluster. Kafka internals: log segments, ISR, producer throughput. SQL Server as Kafka consumer via Spring Boot.
