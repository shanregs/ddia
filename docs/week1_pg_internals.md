# Week 1 — PostgreSQL Internals & Database Foundations

> **Phase 1 | Dates: May 17–23 | Baseline Target: 5K TPS**
> **DDIA Chapters: 1, 3 (Part 1) | Udemy: DB Fundamentals, B-Trees, WAL, Buffer Management**

---

## Table of Contents

1. [Theory — DDIA Ch.1: The Three Pillars](#1-theory--ddia-ch1-the-three-pillars)
2. [Theory — DDIA Ch.3: B-Tree Internals](#2-theory--ddia-ch3-b-tree-internals)
3. [Theory — WAL Internals](#3-theory--wal-internals)
4. [Theory — Buffer Pool & Memory](#4-theory--buffer-pool--memory)
5. [Local Machine Setup — MSI Alpha 17 CV, 64 GB, Windows 11](#5-local-machine-setup)
6. [Infrastructure Topology](#6-infrastructure-topology)
7. [Practice Labs — Step by Step](#7-practice-labs)
8. [Spring Boot Integration](#8-spring-boot-integration)
9. [Evidence to Collect](#9-evidence-to-collect)
10. [Key Tradeoffs to Internalize](#10-key-tradeoffs-to-internalize)
11. [Week 1 Self-Assessment](#11-week-1-self-assessment)
12. [Further Reading & External References](#12-further-reading--external-references)

---

## 1. Theory — DDIA Ch.1: The Three Pillars

### 1.1 The Framework

Chapter 1 gives you the **language to argue tradeoffs** in architecture reviews and ADRs across the entire 12-week programme. Every design decision you make in the four capstones maps back to one or more of these three properties.

```
┌─────────────────────────────────────────────────────────────────┐
│              Three Pillars of Data-Intensive Systems            │
├───────────────┬───────────────────────┬─────────────────────────┤
│  RELIABILITY  │     SCALABILITY       │   MAINTAINABILITY       │
│               │                       │                         │
│  Works correctly   Handles load       Operable, Simple,        │
│  even when    │   increases with      Evolvable                 │
│  faults occur │   reasonable options  │                         │
│               │                       │                         │
│  fault ≠ failure   Load parameters    Operability:             │
│  Design fault- │   → TPS, QPS,        visibility + automation  │
│  tolerance     │     fan-out,         Simplicity:              │
│  mechanisms    │     active users     remove accidental         │
│               │                       complexity               │
│  Chaos Monkey  Vertical vs            Evolvability:            │
│  = deliberate  Horizontal scaling     Avro schema evolution    │
│  fault injection    tradeoffs         in Week 9                │
└───────────────┴───────────────────────┴─────────────────────────┘
```

### 1.2 Reliability — Faults vs Failures

**Key DDIA distinction:**

- **Fault** = one component deviates from spec
- **Failure** = the entire system stops serving users

Your job as an architect is to design fault-tolerance mechanisms that prevent faults from cascading into failures.

```
┌─────────────────────────────────────────────────────────────────┐
│                    Fault Taxonomy                               │
├────────────────────┬────────────────────┬───────────────────────┤
│  Hardware Faults   │  Software Faults   │  Human Errors         │
│                    │                    │                        │
│  Random, independent  Systematic,       Operator config errors  │
│  Disk MTTF 10–50yr    correlated        = leading cause of      │
│  RAID, dual PSU       across nodes      outages (>50%)          │
│                    │                    │                        │
│  Response:         Response:            Response:               │
│  Redundancy        Thorough testing,    Sandbox envs,           │
│  (Patroni HA)      process isolation,  fast rollback,           │
│                    chaos engineering    monitoring+alerts        │
└────────────────────┴────────────────────┴───────────────────────┘
```

**Practical mapping to your stack:**

```
Fault  → PostgreSQL replica lag spikes to 800ms under pgbench load
Failure → Patroni promotes wrong node because etcd quorum was
          simultaneously lost — system stops accepting writes

Fault  → Kafka broker 3 of 5 goes offline
Failure → Producer throws NotEnoughReplicasException because
          min.insync.replicas=2 cannot be met with only 1 ISR
```

The counterintuitive principle from DDIA: **deliberately increasing fault rate** (Toxiproxy, Pumba, Chaos Mesh) builds more confidence than trying to prevent faults. You will apply this in every capstone chaos scenario.

### 1.3 Scalability — Load Parameters & Percentiles

Scalability is never a binary property. DDIA's formulation:

> "If the system grows in a particular way, what are our options for coping with that growth?"

**Your load parameters per capstone:**

| System | Primary Load Parameter | Secondary |
|---|---|---|
| Capstone 1 — Ledger | Write TPS (transactions/sec) | Concurrent connections |
| Capstone 2 — Rides | Location updates/sec | WebSocket connections |
| Capstone 3 — Commerce | Peak TPS during flash sale | Saga step latency |
| Capstone 4 — IoT | Events/sec (sensor ingestion) | State store query latency |

**Why percentiles matter more than averages — tail latency amplification:**

```
Problem: If one end-user request calls 5 backend services,
         and each has a 1% chance of a slow response:

  P(at least one slow) = 1 - (0.99)^5 ≈ 4.9%

At 80K QPS, that's ~3,900 slow requests per second.
Your p99 becomes a large fraction of your users' experience.

Your NFR targets:
  p50 <  10ms  → typical user experience target
  p99 <  50ms  → SLA boundary — breach triggers alert
  p999 < 100ms → long-tail bound; investigate if breached

Measurement: k6 histogram_quantile, pgbench -r per-statement latency
```

**Vertical vs Horizontal — the architect's decision point:**

```
┌──────────────────────────────┬───────────────────────────────┐
│   Vertical Scaling (Scale Up) │  Horizontal Scaling (Scale Out)│
├──────────────────────────────┼───────────────────────────────┤
│ Simpler — single node        │ Complex — distributed state    │
│ Your MSI 64 GB = Phase 1     │ Phase 2+ — Patroni, Kafka      │
│ Hard ceiling on RAM/CPU      │ Near-unlimited with sharding   │
│ No distributed system bugs   │ Network partitions, CAP tradeoffs│
│ PostgreSQL single node fast  │ Adds replication lag, 2PC cost │
└──────────────────────────────┴───────────────────────────────┘
Key DDIA insight: "Stateless services scale out easily.
Stateful data systems introduce enormous complexity."
→ This motivates spending 4 weeks on PostgreSQL before Kafka.
```

### 1.4 Maintainability — Operability, Simplicity, Evolvability

```
┌─────────────────────────────────────────────────────────────────┐
│              Maintainability Sub-Properties                     │
├─────────────────┬──────────────────────┬────────────────────────┤
│  OPERABILITY    │    SIMPLICITY        │   EVOLVABILITY         │
│                 │                      │                        │
│  Grafana SLO    │  Essential vs        │  Avro schema           │
│  dashboards     │  Accidental          │  v1→v2→v3 (Week 9)    │
│                 │  complexity          │                        │
│  Prometheus     │                      │  System adapts to      │
│  alerts         │  Essential: no-      │  new requirements      │
│                 │  double-spend in     │  without downtime      │
│  Distributed    │  a ledger (inherent) │                        │
│  traces via     │                      │  FULL_TRANSITIVE       │
│  Jaeger         │  Accidental: 400-    │  compat in Schema      │
│                 │  line SQL query      │  Registry              │
│  Structured     │  (your abstraction   │                        │
│  logging via    │  problem)            │  Rolling deploys,      │
│  Loki           │                      │  no migration locks    │
└─────────────────┴──────────────────────┴────────────────────────┘
```

---

## 2. Theory — DDIA Ch.3: B-Tree Internals

### 2.1 Why B-Trees Are PostgreSQL's Default

PostgreSQL uses B-trees for all standard indexes (`CREATE INDEX` without specifying type defaults to B-tree). Understanding the physical structure tells you:
- When an index helps vs hurts
- Why `VACUUM` is not optional
- What `EXPLAIN BUFFERS` is actually measuring

### 2.2 B-Tree Page Layout

```
┌─────────────────────────────────────────────────────────────────┐
│                 PostgreSQL B-Tree Structure                     │
│                  (8 KB pages throughout)                        │
│                                                                 │
│         ┌─────────────────────────────┐                        │
│         │        ROOT PAGE            │  level 2               │
│         │  type=r, branching ~400     │                        │
│         └──────────┬──────────────────┘                        │
│                    │                                            │
│          ┌─────────┴──────────┐                                │
│          ▼                    ▼                                 │
│  ┌───────────────┐    ┌───────────────┐                        │
│  │ INTERNAL PAGE │    │ INTERNAL PAGE │  level 1               │
│  │ key ranges +  │    │ key ranges +  │                        │
│  │ child ptrs    │    │ child ptrs    │                        │
│  └──────┬────────┘    └────────┬──────┘                        │
│         │                      │                               │
│   ┌─────┴─────┐          ┌─────┴─────┐                        │
│   ▼           ▼          ▼           ▼                         │
│  ┌─────┐   ┌─────┐   ┌─────┐   ┌─────────────┐               │
│  │Leaf │←→│Leaf │←→│Leaf │←→│  Leaf PAGE  │  level 0        │
│  │ pg  │   │ pg  │   │ pg  │   │  OVERFULL   │               │
│  └──┬──┘   └──┬──┘   └──┬──┘   └──────┬──────┘               │
│     │         │         │             │ PAGE SPLIT             │
│     ▼         ▼         ▼             ▼  → 2 half-full pages  │
│  ┌──────────────────────────────────────────────┐             │
│  │              HEAP FILE                       │             │
│  │  ctid = (page_number, tuple_offset)          │             │
│  │  Leaf entries point here via ctid            │             │
│  └──────────────────────────────────────────────┘             │
│                                                                 │
│  Sibling pointers ←→ allow range scans without                 │
│  returning to root (ORDER BY traversal)                        │
└─────────────────────────────────────────────────────────────────┘
```

**Branching factor math — why tree depth barely grows with table size:**

```
Page size: 8 KB = 8,192 bytes
Index entry for BIGINT key + ctid pointer: ~20 bytes
Branching factor: 8192 / 20 ≈ 400 child pointers per internal page

Tree height formula: ceil(log_400(N))

  N = 1,000,000 rows  → ceil(log_400(1M))   = ceil(3.28) = 4 levels
  N = 1,000,000,000   → ceil(log_400(1B))   = ceil(4.94) = 5 levels
  N = 100,000,000,000 → ceil(log_400(100B)) = ceil(5.94) = 6 levels

→ Index scans are near O(1) regardless of table size.
  A 1B-row table still traverses ≤5 pages.
  Each page = one disk I/O if not in shared_buffers.
```

### 2.3 Page Splits and Fill Factor

```
┌─────────────────────────────────────────────────────────────────┐
│                    Page Split Sequence                          │
│                                                                 │
│  BEFORE:                                                        │
│  ┌──────────────────────────────────┐                          │
│  │ Leaf page [100% full]            │                          │
│  │ [key:1][key:5][key:9]...[key:99] │ ← INSERT key:50 → FULL  │
│  └──────────────────────────────────┘                          │
│                                                                 │
│  SPLIT SEQUENCE (3 WAL records written):                        │
│  1. Write WAL record for new page creation                      │
│  2. Write WAL record for modified original page                 │
│  3. Write WAL record for parent page update (new child pointer) │
│                                                                 │
│  AFTER:                                                         │
│  ┌───────────────────┐    ┌───────────────────┐               │
│  │ Leaf page A [50%] │←──→│ Leaf page B [50%] │               │
│  │ [key:1]..[key:49] │    │ [key:50]..[key:99]│               │
│  └───────────────────┘    └───────────────────┘               │
│           ↑                          ↑                          │
│    Parent updated with new boundary key                        │
│                                                                 │
│  fillfactor = 70 → leave 30% space → fewer future splits       │
│                                                                 │
│  USE CASE:                                                      │
│  fillfactor=100 → append-only (ledger_entries, sensor_events)  │
│  fillfactor=70  → update-heavy (accounts.balance, orders.status)│
└─────────────────────────────────────────────────────────────────┘
```

### 2.4 B-Tree vs LSM-Tree — The Core Tradeoff

```
┌──────────────────────────┬──────────────────────────────────────┐
│       B-TREE             │            LSM-TREE (RocksDB)        │
│  (PostgreSQL default)    │  (Kafka Streams state stores)        │
├──────────────────────────┼──────────────────────────────────────┤
│ Fixed 8 KB pages         │ Variable-size SSTable segments       │
│ Overwrite in place       │ Append-only, sequential writes       │
│ WAL for crash recovery   │ Memtable + WAL for durability        │
│                          │                                      │
│ READS: Fast (3-4 hops)   │ READS: Slower (check memtable +     │
│ predictable, O(log n)    │ multiple SSTables at compaction      │
│                          │ levels) → Bloom filters help         │
│ WRITES: Random I/O,      │ WRITES: Sequential I/O, high        │
│ write amplification      │ throughput — ideal for write-heavy  │
│ (WAL + page write)       │ (compaction write amplification)     │
│                          │                                      │
│ Key exists ONCE in index │ Key may exist in multiple segments  │
│ → strong tx isolation    │ → background compaction merges them  │
│                          │                                      │
│ Predictable p99 latency  │ Compaction spikes can cause p99      │
│                          │ outliers (monitor closely)           │
│                          │                                      │
│ USE: OLTP, ledger, rides  │ USE: High-ingest IoT, Kafka Streams,│
│ where read latency and   │ write-optimised time-series          │
│ tx semantics matter      │ (ClickHouse, RocksDB state stores)  │
└──────────────────────────┴──────────────────────────────────────┘

Week 2 Lab: Benchmark PostgreSQL (B-Tree) vs RocksDB (LSM) directly.
```

---

## 3. Theory — WAL Internals

### 3.1 WAL Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    WAL Write Path                               │
│                                                                 │
│  Client                                                         │
│    │  COMMIT;                                                   │
│    ▼                                                            │
│  ┌────────────────────┐                                         │
│  │   WAL Buffer       │  in shared memory                      │
│  │   wal_buffers=64MB │  ← records appended here first         │
│  └─────────┬──────────┘                                         │
│            │  flush (fsync)                                     │
│            ▼   ② synchronous_commit=on waits HERE              │
│  ┌────────────────────────────────────────────────────┐        │
│  │   WAL Segment File  (pg_wal/ directory)            │        │
│  │   16 MB per file · LSN monotonically increasing   │        │
│  │   000000010000000000000001 (segment filename)      │        │
│  └─────────┬──────────────────────────────────────────┘        │
│            │  ACK to client ← returned after WAL flush         │
│            │                                                    │
│  ┌─────────▼──────────┐                                         │
│  │  shared_buffers    │  dirty pages modified in memory        │
│  │  (B-tree pages,    │  NOT yet on disk                       │
│  │   heap pages)      │                                         │
│  └─────────┬──────────┘                                         │
│            │  checkpoint_completion_target=0.9                  │
│            ▼  (spread checkpoint I/O over 90% of interval)     │
│  ┌────────────────────────────────────────────────────┐        │
│  │   Heap + Index Files on Disk                       │        │
│  │   (crash-safe — WAL replayed on restart)           │        │
│  └────────────────────────────────────────────────────┘        │
│                                                                 │
│  CRASH RECOVERY: PostgreSQL replays WAL records from           │
│  last checkpoint LSN → brings heap + indexes to               │
│  consistent state without data loss                            │
└─────────────────────────────────────────────────────────────────┘
```

### 3.2 WAL Level Modes

```
┌─────────────────────────────────────────────────────────────────┐
│                  wal_level Comparison                           │
├────────────────┬────────────────────────┬───────────────────────┤
│  wal_level     │  WAL Content           │  Use Case             │
├────────────────┼────────────────────────┼───────────────────────┤
│  minimal       │  Just crash recovery   │  Standalone, no CDC   │
│                │  Minimal WAL volume    │  Not for our labs     │
├────────────────┼────────────────────────┼───────────────────────┤
│  replica       │  + streaming rep info  │  Read replicas only   │
│                │  Supports pg_basebackup│  No logical decoding  │
├────────────────┼────────────────────────┼───────────────────────┤
│  logical ✅    │  + row-level changes   │  Debezium CDC (Week9) │
│  (our setting) │  +5-10% WAL overhead   │  Logical replication  │
│                │  Required for pgoutput │  Schema evolution lab │
└────────────────┴────────────────────────┴───────────────────────┘

Set wal_level=logical from Day 1.
Changing it later requires a PostgreSQL restart — painful under load.
```

### 3.3 synchronous_commit Tradeoffs

```
┌─────────────────────────────────────────────────────────────────┐
│            synchronous_commit Decision Matrix                   │
├──────────────────┬──────────────┬────────────┬──────────────────┤
│  Setting         │  Durability  │  Latency   │  Use In          │
├──────────────────┼──────────────┼────────────┼──────────────────┤
│  on              │  No data loss│  Highest   │  Ledger payments │
│                  │  WAL flushed │  ~1-5ms    │  Any financial   │
│                  │  on primary  │  added     │  transaction     │
│                  │  + sync rep  │            │                  │
├──────────────────┼──────────────┼────────────┼──────────────────┤
│  local           │  Primary safe│  Medium    │  Analytics writes│
│                  │  Replica may │  ~1-2ms    │  Non-critical    │
│                  │  lag         │  added     │  audit logs      │
├──────────────────┼──────────────┼────────────┼──────────────────┤
│  remote_write    │  Replica OS  │  Lower     │  Read-heavy      │
│                  │  crash=loss  │            │  replicas only   │
├──────────────────┼──────────────┼────────────┼──────────────────┤
│  off             │  Up to 200ms │  Lowest    │  NEVER on ledger │
│                  │  data loss   │  (wal_     │  OK for ClickHse │
│                  │  window      │  writer_   │  bulk analytics  │
│                  │              │  delay)    │  writes          │
└──────────────────┴──────────────┴────────────┴──────────────────┘

Measure impact in Lab 1.2:
  pgbench with synchronous_commit=on  → baseline TPS
  pgbench with synchronous_commit=off → compare TPS gain vs risk
```

### 3.4 LSN — Log Sequence Number

```sql
-- LSN is a 64-bit byte offset in the WAL stream
-- Format: segment/offset  e.g.  0/3A7F2B10

SELECT pg_current_wal_lsn();       -- current write position (primary)
SELECT pg_last_wal_replay_lsn();   -- replay position (replica)

-- Replication lag in bytes
SELECT pg_wal_lsn_diff(
    pg_current_wal_lsn(),
    pg_last_wal_replay_lsn()
) AS replica_lag_bytes;

-- Convert lag to approximate time (rough — depends on WAL rate)
-- If WAL rate = 10 MB/s and lag = 5 MB → ~500ms lag
```

---

## 4. Theory — Buffer Pool & Memory

### 4.1 Buffer Pool Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                shared_buffers — Clock-Sweep Eviction            │
│                                                                 │
│  Total shared_buffers: 2 GB (Week 1 lab) → 262,144 × 8KB slots │
│                                                                 │
│  ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐       │
│  │slot 1  │ │slot 2  │ │slot 3  │ │slot 4  │ │slot 5  │       │
│  │accounts│ │orders  │ │ledger  │ │idx_pkey│ │analytic│  ...  │
│  │usage:5 │ │usage:4 │ │usage:3 │ │usage:2 │ │usage:0 │       │
│  │HOT     │ │WARM    │ │WARM    │ │COOLING │ │EVICT ← │       │
│  └────────┘ └────────┘ └────────┘ └────────┘ └────────┘       │
│                                                       ↑         │
│                                              clock hand         │
│                                                                 │
│  Algorithm (per page access):                                   │
│    usage_count++  (capped at 5)                                 │
│                                                                 │
│  Algorithm (when new page needed from disk):                    │
│    SWEEP: if usage_count > 0 → decrement, skip                 │
│           if usage_count == 0 → EVICT, load new page           │
│                                                                 │
│  Hot tables (accounts, orders) survive eviction.               │
│  Cold analytics tables get swept out — by design.              │
│                                                                 │
│  Observe: pg_statio_user_tables                                 │
│    heap_blks_hit  / (heap_blks_hit + heap_blks_read)           │
│    Target: > 99% for OLTP hot tables                           │
└─────────────────────────────────────────────────────────────────┘
```

### 4.2 Memory Sizing for MSI Alpha 17 CV (64 GB)

```
┌─────────────────────────────────────────────────────────────────┐
│              Memory Allocation — Your Machine                   │
│                                                                 │
│  Total RAM: 64 GB                                               │
│  ├── Windows 11 + processes:        ~16 GB reserved            │
│  └── WSL2 (.wslconfig memory=48GB):  48 GB                     │
│       ├── Docker stack (Week 1):     ~10 GB                    │
│       │    ├── PostgreSQL:            8 GB (limit)             │
│       │    │    ├── shared_buffers:   2 GB (25% of PG limit)   │
│       │    │    ├── effective_cache:  6 GB (planner hint)      │
│       │    │    └── work_mem:        64 MB (per operation)     │
│       │    ├── Prometheus:            1 GB                     │
│       │    ├── Grafana:             512 MB                     │
│       │    ├── pgAdmin:             512 MB                     │
│       │    └── pg_exporter:         128 MB                     │
│       ├── Spring Boot microservice:  ~1 GB                     │
│       └── WSL2 kernel + headroom:  ~37 GB free                 │
│                                                                 │
│  PARAMETER SEMANTICS:                                           │
│  shared_buffers:     ACTUALLY ALLOCATED — real memory usage    │
│  effective_cache_size: HINT ONLY — tells planner available      │
│                         OS + buffer cache (no allocation)       │
│  work_mem:           PER OPERATION — 50 conns × 2 ops = 6.4GB  │
│                       if all run sorts simultaneously           │
│  maintenance_work_mem: VACUUM, CREATE INDEX — set high (512MB) │
└─────────────────────────────────────────────────────────────────┘
```

### 4.3 Query Planner Memory Decisions

```sql
-- The planner uses effective_cache_size to choose between:

-- Sequential scan (preferred when table fits in cache)
-- "I know 6GB of cache is available — seq scan is fine"
EXPLAIN SELECT * FROM orders WHERE amount > 5000;
-- → Seq Scan on orders (cost=0.00..28450.00 rows=500000)

-- Index scan (preferred when table is large relative to cache)
-- "Cache too small — use index to avoid reading full table"
EXPLAIN SELECT * FROM orders WHERE order_id = 42;
-- → Index Scan using orders_pkey on orders (cost=0.43..8.45 rows=1)

-- Force a specific plan to understand cost model:
SET enable_seqscan = off;  -- force index scan
EXPLAIN SELECT * FROM orders WHERE amount > 5000;
RESET enable_seqscan;
```

---

## 5. Local Machine Setup

### 5.1 WSL2 Tuning — Critical First Step

**Create `%USERPROFILE%\.wslconfig`** (i.e., `C:\Users\YourName\.wslconfig`):

```ini
[wsl2]
# Allocate 48 GB to WSL2 — leaves 16 GB for Windows + apps
memory=48GB

# Match your CPU core count (MSI Alpha 17 has 8–16 cores depending on model)
processors=8

# WSL2 swap — keep small, PG should stay in RAM
swap=8GB

# Faster disk I/O for Docker volumes
kernelCommandLine=cgroup.memory=nokmem systemd.unified_cgroup_hierarchy=1

[experimental]
# Return unused WSL2 memory back to Windows when idle
# Critical for container-heavy workloads — prevents Windows slowdown
autoMemoryReclaim=gradual

# Sparse VHD — reclaim disk space from deleted Docker images
sparseVhd=true
```

**Apply and verify:**

```powershell
# In PowerShell (Admin)
wsl --shutdown
Start-Sleep -Seconds 8
wsl

# Inside WSL2 — verify memory
free -h
# Should show: total ~48G, used <1G initially

# Verify Docker sees the memory
docker info | grep -i memory
# Should show: Total Memory: ~48GiB
```

### 5.2 Docker Desktop Configuration

```
Docker Desktop → Settings:

  Resources → Advanced:
    CPUs:            8        ← match your core count
    Memory:         48 GB    ← CRITICAL — must match .wslconfig
    Swap:            4 GB
    Disk image size: 200 GB  ← headroom for full 12-week stack

  General:
    ✅ Use WSL 2 based engine
    ✅ Use the WSL 2 backend

  Docker Engine (daemon.json additions):
    {
      "log-driver": "json-file",
      "log-opts": { "max-size": "100m", "max-file": "3" },
      "default-ulimits": { "nofile": { "Hard": 65536, "Soft": 65536 } }
    }
```

### 5.3 Directory Structure

```powershell
# PowerShell — create your 12-week study workspace
New-Item -ItemType Directory -Path C:\ddia-study
Set-Location C:\ddia-study

# Week folders
1..12 | ForEach-Object { New-Item -ItemType Directory -Path "week$_" }

# Week 1 sub-structure
@("docker","docker\init-scripts","docker\prometheus",
  "docker\grafana\dashboards","docker\grafana\datasources",
  "sql","scripts","results") | ForEach-Object {
    New-Item -ItemType Directory -Path "week1\$_"
}
```

---

## 6. Infrastructure Topology

### 6.1 C4 Context Diagram

```
┌──────────────────────────────────────────────────────────────────────┐
│          [System Context] — Week 1 PostgreSQL Lab                    │
│          MSI Alpha 17 CV · 64 GB RAM · Windows 11 + WSL2            │
│                                                                      │
│   ┌─────────────────┐                                               │
│   │   You           │  Software Architect                           │
│   │   [Person]      │  Develops & observes                          │
│   └────────┬────────┘                                               │
│            │  develops / observes                                    │
│    ┌───────▼──────────────────────────────────────────────────┐    │
│    │  Spring Boot 3.5 Microservice  [Container: Java 25]      │    │
│    │  HikariCP pool=50 · port 8080                            │    │
│    │  Connects to PostgreSQL via JDBC                         │    │
│    └───────┬──────────────────────────────────────────────────┘    │
│            │                                                         │
│    ┌───────▼──────────────────────────────────────────────────┐    │
│    │           Docker Compose Stack                            │    │
│    │                                                           │    │
│    │  ┌──────────────┐   ┌──────────────┐  ┌──────────────┐  │    │
│    │  │ PostgreSQL 16│   │  pg_exporter │  │   pgbench    │  │    │
│    │  │ port 5432    │──▶│  port 9187   │  │  load gen    │  │    │
│    │  │ 8 GB limit   │   └──────┬───────┘  └──────┬───────┘  │    │
│    │  └──────┬───────┘          │                  │           │    │
│    │         │           scrape │            load  │           │    │
│    │  ┌──────▼───────┐  ┌──────▼───────┐          │           │    │
│    │  │   pgAdmin 4  │  │  Prometheus  │◀─────────┘           │    │
│    │  │   port 5050  │  │  port 9090   │                      │    │
│    │  └──────────────┘  └──────┬───────┘                      │    │
│    │                           │  query                        │    │
│    │                    ┌──────▼───────┐                      │    │
│    │                    │   Grafana    │                       │    │
│    │                    │   port 3000  │                       │    │
│    │                    └──────────────┘                      │    │
│    └───────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────┘
```

### 6.2 C4 Container Diagram — PostgreSQL Internals

```
┌─────────────────────────────────────────────────────────────────┐
│              PostgreSQL 16 Internal Architecture                │
│                                                                 │
│  Client Connection (psql / JDBC / pgbench)                      │
│         │                                                       │
│         ▼                                                       │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Postmaster (listener process · port 5432)              │   │
│  │  → forks one Backend Process per connection             │   │
│  └─────────────────┬───────────────────────────────────────┘   │
│                    │                                            │
│  ┌─────────────────▼───────────────────────────────────────┐   │
│  │              Shared Memory                               │   │
│  │                                                          │   │
│  │  ┌──────────────────┐  ┌──────────────────────────────┐ │   │
│  │  │  shared_buffers  │  │       WAL Buffer             │ │   │
│  │  │     2 GB         │  │       wal_buffers=64MB       │ │   │
│  │  │  262K × 8KB slots│  │  Appended before disk flush  │ │   │
│  │  │  clock-sweep LRU │  └──────────────────────────────┘ │   │
│  │  └──────────────────┘                                   │   │
│  │  ┌──────────────────────────────────────────────────┐   │   │
│  │  │  Lock Table · Proc Array · Commit Log (clog)     │   │   │
│  │  └──────────────────────────────────────────────────┘   │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Background Processes:                                          │
│  ┌─────────────┐ ┌──────────────┐ ┌────────────┐ ┌──────────┐ │
│  │  bgwriter   │ │  checkpointer│ │  autovacuum│ │wal sender│ │
│  │  dirty pages│ │  WAL → disk  │ │  dead tuple│ │replicate │ │
│  │  → disk     │ │  fsync       │ │  reclaim   │ │to replica│ │
│  └─────────────┘ └──────────────┘ └────────────┘ └──────────┘ │
│                                                                 │
│  Storage:                                                       │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  $PGDATA/                                               │   │
│  │  ├── base/         ← table and index heap files         │   │
│  │  ├── pg_wal/       ← WAL segment files (16 MB each)    │   │
│  │  ├── pg_stat/      ← statistics                        │   │
│  │  └── postgresql.conf, pg_hba.conf                      │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### 6.3 Docker Compose File

**`C:\ddia-study\week1\docker\docker-compose.yml`:**

```yaml
version: '3.9'

networks:
  ddia-net:
    driver: bridge

volumes:
  pg_data:
  prometheus_data:
  grafana_data:

services:

  # ─────────────────────────────────────────────────────────────
  # PostgreSQL 16 — Primary (wal_level=logical from day 1)
  # ─────────────────────────────────────────────────────────────
  postgres:
    image: postgres:16
    container_name: pg-primary
    restart: unless-stopped
    networks: [ddia-net]
    environment:
      POSTGRES_USER: ddia
      POSTGRES_PASSWORD: ddia_secret
      POSTGRES_DB: labdb
    command: >
      postgres
        -c wal_level=logical
        -c max_replication_slots=10
        -c max_wal_senders=10
        -c synchronous_commit=on
        -c shared_buffers=2GB
        -c effective_cache_size=6GB
        -c work_mem=64MB
        -c maintenance_work_mem=512MB
        -c checkpoint_completion_target=0.9
        -c wal_buffers=64MB
        -c default_statistics_target=200
        -c random_page_cost=1.1
        -c log_min_duration_statement=100
        -c log_checkpoints=on
        -c log_connections=on
        -c log_lock_waits=on
        -c log_temp_files=0
        -c track_io_timing=on
        -c track_functions=all
        -c pg_stat_statements.track=all
        -c autovacuum_vacuum_scale_factor=0.05
        -c autovacuum_analyze_scale_factor=0.02
    volumes:
      - pg_data:/var/lib/postgresql/data
      - ./init-scripts:/docker-entrypoint-initdb.d
    ports:
      - "5432:5432"
    deploy:
      resources:
        limits:
          memory: 8G
        reservations:
          memory: 4G
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ddia -d labdb"]
      interval: 10s
      timeout: 5s
      retries: 5

  # ─────────────────────────────────────────────────────────────
  # pgAdmin 4 — Query browser + EXPLAIN visualiser
  # ─────────────────────────────────────────────────────────────
  pgadmin:
    image: dpage/pgadmin4:latest
    container_name: pgadmin
    restart: unless-stopped
    networks: [ddia-net]
    environment:
      PGADMIN_DEFAULT_EMAIL: admin@ddia.local
      PGADMIN_DEFAULT_PASSWORD: admin
      PGADMIN_CONFIG_SERVER_MODE: "False"
    ports:
      - "5050:80"
    deploy:
      resources:
        limits:
          memory: 512M
    depends_on:
      postgres:
        condition: service_healthy

  # ─────────────────────────────────────────────────────────────
  # postgres_exporter — Prometheus metrics from PostgreSQL
  # ─────────────────────────────────────────────────────────────
  pg-exporter:
    image: prometheuscommunity/postgres-exporter:latest
    container_name: pg-exporter
    restart: unless-stopped
    networks: [ddia-net]
    environment:
      DATA_SOURCE_NAME: "postgresql://ddia:ddia_secret@postgres:5432/labdb?sslmode=disable"
    ports:
      - "9187:9187"
    deploy:
      resources:
        limits:
          memory: 128M
    depends_on:
      postgres:
        condition: service_healthy

  # ─────────────────────────────────────────────────────────────
  # Prometheus — Time-series metrics store
  # ─────────────────────────────────────────────────────────────
  prometheus:
    image: prom/prometheus:latest
    container_name: prometheus
    restart: unless-stopped
    networks: [ddia-net]
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - prometheus_data:/prometheus
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.retention.time=7d'
      - '--storage.tsdb.path=/prometheus'
      - '--web.enable-lifecycle'
    ports:
      - "9090:9090"
    deploy:
      resources:
        limits:
          memory: 1G

  # ─────────────────────────────────────────────────────────────
  # Grafana — SLO dashboards (PostgreSQL + pgbench metrics)
  # ─────────────────────────────────────────────────────────────
  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    restart: unless-stopped
    networks: [ddia-net]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_INSTALL_PLUGINS: grafana-clock-panel
      GF_USERS_ALLOW_SIGN_UP: "false"
    volumes:
      - grafana_data:/var/lib/grafana
      - ./grafana/datasources:/etc/grafana/provisioning/datasources:ro
    ports:
      - "3000:3000"
    deploy:
      resources:
        limits:
          memory: 512M
    depends_on: [prometheus]
```

**`week1/docker/prometheus/prometheus.yml`:**

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  - job_name: 'postgres'
    static_configs:
      - targets: ['pg-exporter:9187']
    relabel_configs:
      - source_labels: [__address__]
        target_label: instance
        replacement: 'pg-primary'

  - job_name: 'prometheus'
    static_configs:
      - targets: ['localhost:9090']
```

**`week1/docker/grafana/datasources/prometheus.yml`:**

```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    jsonData:
      timeInterval: "15s"
```

**`week1/docker/init-scripts/01-setup.sql`:**

```sql
-- Enable all extensions needed for Week 1 labs
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE EXTENSION IF NOT EXISTS pageinspect;
CREATE EXTENSION IF NOT EXISTS pgstattuple;
CREATE EXTENSION IF NOT EXISTS pg_buffercache;

-- Create lab schema
CREATE SCHEMA IF NOT EXISTS lab;

-- Verify configuration
SELECT name, setting, unit, source
FROM pg_settings
WHERE name IN (
    'shared_buffers', 'effective_cache_size', 'work_mem',
    'maintenance_work_mem', 'wal_level', 'synchronous_commit',
    'max_replication_slots', 'track_io_timing',
    'autovacuum_vacuum_scale_factor'
)
ORDER BY name;
```

**Start the stack:**

```bash
cd C:\ddia-study\week1\docker
docker compose up -d

# Verify all services healthy
docker compose ps

# Watch PostgreSQL startup logs
docker compose logs -f postgres

# Connect and verify extensions
docker exec -it pg-primary psql -U ddia -d labdb -c "\dx"
```

---

## 7. Practice Labs

### Lab 1.1 — B-Tree Inspection with pageinspect (Day 1 — May 17)

**Goal:** Load 1M rows, inspect actual B-tree page structure, validate branching factor theory.

```sql
-- Connect
docker exec -it pg-primary psql -U ddia -d labdb

-- ① Create representative table
CREATE TABLE lab.orders (
    order_id    BIGSERIAL PRIMARY KEY,
    customer_id INT          NOT NULL,
    amount      NUMERIC(12,2) NOT NULL,
    status      VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX idx_orders_customer ON lab.orders(customer_id);
CREATE INDEX idx_orders_status   ON lab.orders(status)
    WHERE status = 'PENDING';          -- partial index

-- ② Load 1M rows (generate_series is faster than looping INSERT)
INSERT INTO lab.orders (customer_id, amount, status, created_at)
SELECT
    (random() * 100000)::INT,
    (random() * 10000)::NUMERIC(12,2),
    (ARRAY['PENDING','COMPLETED','FAILED'])[floor(random()*3+1)],
    now() - (random() * INTERVAL '365 days')
FROM generate_series(1, 1000000);

-- ③ Observe table and index sizes
SELECT
    pg_size_pretty(pg_relation_size('lab.orders'))         AS table_size,
    pg_size_pretty(pg_indexes_size('lab.orders'))          AS indexes_size,
    pg_size_pretty(pg_total_relation_size('lab.orders'))   AS total_size;

-- ④ Inspect B-tree metadata
SELECT * FROM bt_metap('lab.orders_pkey');
-- KEY OUTPUT:
--   magic:        340322 (B-tree magic number)
--   version:      4
--   root:         3 (root page number — varies)
--   level:        2 (depth of tree)
--   fastroot:     3
--   numleafpages: N  ← count this
--   numpages:     N  ← total pages

-- ⑤ Inspect root page stats
-- Replace '3' with actual root page from bt_metap above
SELECT * FROM bt_page_stats('lab.orders_pkey', 3);
-- KEY COLUMNS:
--   type:          r=root, i=internal, l=leaf
--   live_items:    index entries on this page
--   avg_item_size: avg bytes per entry
--   free_size:     bytes available
--   btpo_level:    tree depth of this page

-- ⑥ Inspect leaf page items (replace 4 with an actual leaf page number)
SELECT itemoffset, ctid, data
FROM bt_page_items('lab.orders_pkey', 4)
LIMIT 10;
-- ctid = (heap_page, heap_offset) — points to actual row

-- ⑦ Verify branching factor
-- Count pages per level across the whole tree:
SELECT
    s.btpo_level,
    count(*) AS pages_at_level
FROM generate_series(1, 5000) n
CROSS JOIN LATERAL (
    SELECT btpo_level
    FROM bt_page_stats('lab.orders_pkey', n)
) s
WHERE n <= (SELECT numpages FROM bt_metap('lab.orders_pkey'))
GROUP BY s.btpo_level
ORDER BY s.btpo_level;
```

**What to record:**

```
Tree depth (max btpo_level):        ___
Number of leaf pages:               ___
Number of internal pages:           ___
Average items per leaf page:        ___  (live_items column)
Calculated branching factor:        leaf_pages / internal_pages ≈ ___
Predicted branching factor:         8192 / avg_item_size ≈ ___
Match?                              YES / NO
```

---

### Lab 1.2 — WAL Inspection with pg_waldump (Day 2 — May 19)

**Goal:** Read actual WAL records, measure WAL volume per transaction, test `synchronous_commit` tradeoff.

```sql
-- ① Capture LSN before transaction
SELECT pg_current_wal_lsn() AS before_lsn;
-- Save: e.g., 0/1F3A0000

-- ② Run a 2-statement transaction
BEGIN;
INSERT INTO lab.orders (customer_id, amount, status)
VALUES (42, 999.99, 'PENDING');
UPDATE lab.orders SET status = 'COMPLETED' WHERE order_id = 1;
COMMIT;

-- ③ Capture LSN after
SELECT pg_current_wal_lsn() AS after_lsn;
-- Save: e.g., 0/1F3B2E8

-- ④ Compute WAL bytes generated
SELECT pg_wal_lsn_diff('0/1F3B2E8', '0/1F3A0000') AS wal_bytes_for_txn;

-- ⑤ Get segment filename
SELECT pg_walfile_name('0/1F3A0000') AS segment_file;
```

```bash
# ⑥ Dump WAL records inside container
docker exec -it pg-primary bash

pg_waldump \
  --path=/var/lib/postgresql/data/pg_wal \
  --start=0/1F3A0000 \
  --end=0/1F3B2E8 \
  /var/lib/postgresql/data/pg_wal/000000010000000000000001 \
  2>&1 | head -60
```

**WAL record types you will see:**

```
rmgr: Heap        desc: INSERT off 1, flags 0x00        ← row insert
rmgr: Heap        desc: UPDATE old_off 1 new_off 2      ← row update
rmgr: Btree       desc: INSERT_LEAF off 342             ← index updated
rmgr: Transaction desc: COMMIT 2024-05-19 ...           ← commit record
```

**Record WAL volume:**

```
WAL bytes for 2-statement transaction (sync_commit=on):  ___ bytes
```

**Test `synchronous_commit` performance impact:**

```bash
# Baseline with synchronous_commit=on
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 50 -j 4 -T 60 \
  --select-only=false 2>&1 | grep "tps ="

# Change to off
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "ALTER SYSTEM SET synchronous_commit = off; SELECT pg_reload_conf();"

# Re-benchmark
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 50 -j 4 -T 60 2>&1 | grep "tps ="

# CRITICAL: restore to on
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "ALTER SYSTEM SET synchronous_commit = on; SELECT pg_reload_conf();"
```

**Record:**

```
TPS with synchronous_commit=on:   ___
TPS with synchronous_commit=off:  ___
TPS improvement (%):              ___
Data loss window with off:        up to wal_writer_delay = 200ms
Decision: Never use off for financial transactions.
```

---

### Lab 1.3 — Buffer Pool Observation (Day 3 — May 21)

**Goal:** Measure buffer hit ratio cold vs warm, observe clock-sweep with pg_buffercache, understand shared_buffers impact.

```sql
-- ① Reset all statistics
SELECT pg_stat_reset();

-- ② Cold read (first access — pages load from disk)
SELECT count(*) FROM lab.orders WHERE amount > 5000;

-- ③ Measure buffer stats immediately after cold read
SELECT
    relname,
    heap_blks_read                                      AS disk_reads,
    heap_blks_hit                                       AS cache_hits,
    round(
        heap_blks_hit::numeric /
        nullif(heap_blks_hit + heap_blks_read, 0) * 100, 2
    )                                                   AS hit_ratio_pct
FROM pg_statio_user_tables
WHERE relname = 'orders';
-- Expect: hit_ratio ~20-60% on cold read (depends on table vs buffer size)

-- ④ Warm read (same query — pages now in shared_buffers)
SELECT count(*) FROM lab.orders WHERE amount > 5000;

-- ⑤ Measure again — hit_ratio should be ~99-100%
SELECT
    relname,
    heap_blks_read  AS disk_reads,
    heap_blks_hit   AS cache_hits,
    round(heap_blks_hit::numeric/nullif(heap_blks_hit+heap_blks_read,0)*100,2)
        AS hit_ratio_pct
FROM pg_statio_user_tables
WHERE relname = 'orders';

-- ⑥ Observe buffer pool contents
SELECT
    c.relname,
    count(*)                        AS cached_pages,
    pg_size_pretty(count(*) * 8192) AS cached_size,
    round(count(*) * 8192.0 /
        (SELECT setting::bigint * 1024 FROM pg_settings
         WHERE name = 'shared_buffers') * 100, 2)
        AS pct_of_shared_buffers
FROM pg_buffercache bc
JOIN pg_class c ON bc.relfilenode = c.relfilenode
WHERE bc.relfilenode IS NOT NULL
GROUP BY c.relname
ORDER BY cached_pages DESC
LIMIT 15;

-- ⑦ Check for dirty pages (unflushed)
SELECT
    isdirty,
    count(*) AS pages,
    pg_size_pretty(count(*) * 8192) AS size
FROM pg_buffercache
GROUP BY isdirty;
```

---

### Lab 1.4 — pgbench Baseline: 5K TPS Target (Day 4 — May 23)

**Goal:** Establish Week 1 performance baseline. Document it — this is your comparison point for all future weeks.

```bash
# ① Initialize pgbench dataset (scale=100 = ~1.5GB data)
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -i -s 100 --foreign-keys --quiet

# ② Run standard TPC-B workload
# -c 50: 50 concurrent clients
# -j 4:  4 worker threads
# -T 120: 120 seconds duration
# -r:    per-statement latency report
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 50 -j 4 -T 120 -r \
  2>&1 | tee /tmp/pgbench_week1_baseline.txt

# ③ Copy results out
docker cp pg-primary:/tmp/pgbench_week1_baseline.txt \
  C:\ddia-study\week1\results\baseline_tps.txt
```

**While pgbench is running — in a second terminal:**

```bash
# Open second psql session
docker exec -it pg-primary psql -U ddia -d labdb

-- Watch buffer hit ratio live
\watch 5
SELECT
    sum(heap_blks_read)  AS disk_reads,
    sum(heap_blks_hit)   AS cache_hits,
    round(sum(heap_blks_hit)::numeric /
          nullif(sum(heap_blks_hit + heap_blks_read),0) * 100, 2)
          AS overall_hit_ratio
FROM pg_statio_user_tables;
```

**Watch WAL throughput in Grafana:**
- Open `http://localhost:3000` → Import dashboard ID `9628` (PostgreSQL Exporter)
- Key panels: `pg_stat_bgwriter_buffers_checkpoint`, `pg_stat_replication_pg_wal_lsn_diff`

**Results template to save in `week1/results/baseline_tps.txt`:**

```
═══════════════════════════════════════════════════════
  Week 1 pgbench Baseline — 2025-05-23
═══════════════════════════════════════════════════════
Machine:          MSI Alpha 17 CV · 64 GB RAM · Win11
Docker memory:    48 GB WSL2
PG version:       16.x
shared_buffers:   2 GB
synchronous_commit: on
pgbench scale:    100 (~1.5 GB)

Clients:  50  |  Threads: 4  |  Duration: 120s

TPS (including connections):  ___
TPS (excluding connections):  ___
Latency average:              ___ ms
Latency stddev:               ___ ms

Per-statement latencies:
  BEGIN:    ___ ms
  UPDATE:   ___ ms (pgbench_accounts balance update)
  SELECT:   ___ ms (pgbench_branches)
  INSERT:   ___ ms (pgbench_history)
  COMMIT:   ___ ms

Buffer hit ratio during test:  ___%
WAL rate during test:          ___ MB/s
═══════════════════════════════════════════════════════
TARGET: 5,000 TPS — ACHIEVED: YES / NO
═══════════════════════════════════════════════════════
```

---

### Lab 1.5 — EXPLAIN BUFFERS Analysis (Day 4 — ongoing)

**Goal:** Read every node in an EXPLAIN output. This is a daily habit, not a one-time lab.

```sql
-- Always use this full form for investigation
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT o.order_id, o.amount, o.customer_id
FROM lab.orders o
WHERE o.customer_id = 42
  AND o.amount > 100
ORDER BY o.created_at DESC
LIMIT 10;

-- Read the output — key things to understand:
-- "Seq Scan" → no useful index for this predicate combination
-- "Index Scan" → traversing B-tree pages
-- "Bitmap Index Scan" → building bitmap then heap fetch
-- "Buffers: shared hit=N read=M" → N from shared_buffers, M from disk
-- "actual time=X..Y" → startup time .. total time
-- "rows=N loops=1" → N actual rows (vs estimate — big difference = stale stats)

-- Force statistics update and re-analyze
ANALYZE lab.orders;

-- Compare before/after statistics update
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders WHERE status = 'PENDING';
```

---

## 8. Spring Boot Integration

### 8.1 Dependencies and Configuration

```xml
<!-- pom.xml -->
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-jpa</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-actuator</artifactId>
    </dependency>
    <dependency>
        <groupId>io.micrometer</groupId>
        <artifactId>micrometer-registry-prometheus</artifactId>
    </dependency>
    <dependency>
        <groupId>org.postgresql</groupId>
        <artifactId>postgresql</artifactId>
        <scope>runtime</scope>
    </dependency>
</dependencies>
```

```yaml
# application.yml
spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/labdb
    username: ddia
    password: ddia_secret
    hikari:
      maximum-pool-size: 50          # match pgbench -c 50
      minimum-idle: 10
      connection-timeout: 3000
      idle-timeout: 600000
      max-lifetime: 1800000
      pool-name: ddia-week1-pool
      # Connection validation
      connection-test-query: SELECT 1
      keepalive-time: 30000

  jpa:
    hibernate:
      ddl-auto: validate
    properties:
      hibernate:
        default_schema: lab
        jdbc:
          batch_size: 100            # enable JDBC batching
        order_inserts: true
        order_updates: true

management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus
  metrics:
    export:
      prometheus:
        enabled: true
```

### 8.2 Observing Buffer Hit Ratio from Service Layer

```java
// PostgresInternalsService.java
@Service
@Slf4j
public class PostgresInternalsService {

    private final DataSource dataSource;
    private final MeterRegistry meterRegistry;

    public PostgresInternalsService(DataSource dataSource,
                                     MeterRegistry meterRegistry) {
        this.dataSource = dataSource;
        this.meterRegistry = meterRegistry;
    }

    // Runs every 30s — publishes to Prometheus → Grafana
    @Scheduled(fixedRate = 30_000)
    public void publishBufferHitRatio() {
        String sql = """
            SELECT
                round(
                    sum(heap_blks_hit)::numeric /
                    nullif(sum(heap_blks_hit + heap_blks_read), 0) * 100,
                    2
                ) AS hit_ratio
            FROM pg_statio_user_tables
            WHERE schemaname = 'lab'
            """;

        try (var conn = dataSource.getConnection();
             var stmt = conn.prepareStatement(sql);
             var rs   = stmt.executeQuery()) {

            if (rs.next()) {
                double ratio = rs.getDouble("hit_ratio");
                Gauge.builder("pg.buffer.hit.ratio", () -> ratio)
                     .description("PostgreSQL shared_buffers hit ratio %")
                     .register(meterRegistry);
                log.info("Buffer hit ratio: {}%", ratio);
            }
        } catch (Exception e) {
            log.error("Failed to fetch buffer stats", e);
        }
    }

    // Observe WAL LSN and compute lag
    @Scheduled(fixedRate = 10_000)
    public void publishWalStats() {
        String sql = """
            SELECT
                pg_current_wal_lsn() AS write_lsn,
                pg_wal_lsn_diff(
                    pg_current_wal_lsn(),
                    '0/0'
                ) AS total_wal_bytes
            """;

        try (var conn = dataSource.getConnection();
             var stmt = conn.prepareStatement(sql);
             var rs   = stmt.executeQuery()) {

            if (rs.next()) {
                long totalWalBytes = rs.getLong("total_wal_bytes");
                log.debug("Total WAL written: {} MB",
                    totalWalBytes / (1024 * 1024));
            }
        } catch (Exception e) {
            log.error("Failed to fetch WAL stats", e);
        }
    }
}
```

### 8.3 Demonstrating N+1 vs Batch Fetch

```java
// BAD — N+1 problem: generates 1 + N SQL queries
// Each order triggers a separate SELECT for customer
@Transactional(readOnly = true)
public List<String> getOrderSummariesNPlus1(List<Long> orderIds) {
    // EXPLAIN shows: N separate index scans on customer table
    return orderIds.stream()
        .map(id -> orderRepository.findById(id).orElseThrow())
        .map(o -> o.getCustomerId() + ":" + o.getAmount())
        .toList();
}

// GOOD — single query with JOIN or IN clause
@Query("""
    SELECT o FROM Order o
    WHERE o.orderId IN :ids
    """)
List<Order> findAllByIds(@Param("ids") List<Long> ids);

// Observe the difference in pg_stat_statements:
// SELECT calls, total_time, mean_time
```

---

## 9. Evidence to Collect

Save all of the following in `C:\ddia-study\week1\results\`:

| File | Command | What It Proves |
|---|---|---|
| `btree_structure.txt` | `bt_metap()`, `bt_page_stats()` | B-tree depth validates height formula |
| `btree_pages_per_level.txt` | Level count query | Branching factor matches theory |
| `wal_sample.txt` | `pg_waldump` output | WAL record types per operation |
| `wal_volume_comparison.txt` | Before/after LSN diff | WAL bytes per transaction |
| `sync_commit_benchmark.txt` | pgbench on/off comparison | TPS vs durability tradeoff |
| `buffer_cold_hit_ratio.txt` | `pg_statio_user_tables` | Cold vs warm cache behaviour |
| `buffer_pool_contents.txt` | `pg_buffercache` query | Which relations occupy buffer |
| `baseline_tps.txt` | pgbench output | 5K TPS target achieved? |
| `explain_seq_vs_index.txt` | EXPLAIN BUFFERS output | When planner chooses each path |

---

## 10. Key Tradeoffs to Internalize

These are the decisions you will defend in Capstone ADRs:

**`wal_level=logical` adds ~5–10% WAL overhead.**
Worth paying from Day 1. Changing `wal_level` later requires a PostgreSQL restart — painful under load in production. Debezium in Phase 4 requires this setting.

**`synchronous_commit=on` vs `off`:**
Data loss of even one committed transaction in a financial ledger is catastrophic. `on` is non-negotiable for Capstone 1 payment writes. `off` is acceptable for analytics bulk writes to ClickHouse where you can replay from Kafka. Never use `off` on primary writes without understanding the `wal_writer_delay=200ms` data loss window.

**`shared_buffers=25% of RAM` is a starting point, not a rule.**
On a dedicated DB server with 64 GB you could push to 40–50%. In your Docker stack sharing RAM with Kafka + Grafana + Spring Boot, 2–8 GB per container is realistic. The signal to increase: buffer hit ratio consistently below 99% under load.

**`fillfactor=100` for append-only tables, `fillfactor=70` for updated tables.**
`ledger_entries` is append-only → 100. `accounts.balance` gets updated on every payment → 70. Wrong `fillfactor` means constant page splits → B-tree bloat → index scans get slower over time.

**B-tree vs LSM-tree storage selection:**
B-tree (PostgreSQL) wins on read latency predictability and transactional semantics. LSM-tree (RocksDB / ClickHouse MergeTree) wins on sustained write throughput and compression. Choose based on the dominant workload, not familiarity.

---

## 11. Week 1 Self-Assessment

Answer these without looking at notes. If you struggle, revisit the relevant section.

1. A B-tree index on a `BIGINT` column with 1 billion rows — how many levels deep is it? What is the maximum disk I/Os to find one row assuming the root page is not in cache?

2. A `COMMIT` is executed with `synchronous_commit=on`. Draw the exact sequence of operations from client `COMMIT` to client receiving acknowledgement. Where does each step happen (memory vs disk)?

3. PostgreSQL crashes halfway through a page split — the first new page is written but not the parent pointer update. How does WAL prevent index corruption on restart?

4. Your buffer hit ratio is 82% under load. What does this tell you? What are the three things you check first?

5. You have a table `sensor_events` that receives 100K inserts/sec and is never updated. What `fillfactor` do you set on its B-tree index and why?

6. Explain `effective_cache_size`. Does setting it to 40 GB allocate 40 GB? What happens if you set it too low?

7. A colleague says "just set `synchronous_commit=off` to get better TPS on the financial ledger". What is your counter-argument, and under what conditions would `off` be acceptable?

---

## 12. Further Reading & External References

### DDIA Book — Sections to Re-read

| Section | Topic | Reason |
|---|---|---|
| Ch.1 pp.6–10 | Reliability — faults vs failures | Foundation for all chaos engineering |
| Ch.1 pp.10–17 | Scalability — load parameters, percentiles | Language for NFR discussions |
| Ch.3 pp.79–85 | B-Trees and WAL | Direct PostgreSQL mapping |
| Ch.3 pp.76–79 | SSTables and LSM-Trees | Week 2 benchmark preparation |
| Ch.3 pp.83–85 | Comparing B-Trees and LSM-Trees | The core storage engine tradeoff |

### PostgreSQL Official Documentation

- [Buffer Manager Internals](https://www.postgresql.org/docs/16/storage-page-layout.html) — Page layout, itemid, tuple structure
- [WAL Internals](https://www.postgresql.org/docs/16/wal-internals.html) — LSN, checkpoint, WAL writer
- [pageinspect Extension](https://www.postgresql.org/docs/16/pageinspect.html) — `bt_metap`, `bt_page_stats`, `bt_page_items`
- [pg_buffercache](https://www.postgresql.org/docs/16/pgbuffercache.html) — Inspect shared_buffers contents live
- [pg_stat_statements](https://www.postgresql.org/docs/16/pgstatstatements.html) — Top queries by total_time, mean_time
- [EXPLAIN Output Format](https://www.postgresql.org/docs/16/using-explain.html) — Every node type explained

### Deep-Dive Blog Posts & Papers

- **"Explaining the Postgres Query Optimizer"** — Bruce Momjian (pgcon.org) — walks through every planner node type with real outputs
- **"PostgreSQL MVCC Unmasked"** — Egor Rogov (habr.com) — xmin, xmax, ctid, visibility rules explained with visuals
- **"An Overview of PostgreSQL WAL"** — Hironobu Suzuki (interdb.jp) — The best free resource on WAL internals, checkpoint flow, PITR
- **"The Internals of PostgreSQL"** — Hironobu Suzuki (interdb.jp) — Full online book covering buffer pool, vacuum, query processing
- **"PostgreSQL B-Tree Index — Explained"** — Nikolay Samokhvalov (pgstuff.io)
- **CMU 15-445 Lecture 7: Tree Indexes** (youtube.com/cmu-db-group) — Andy Pavlo on B+ trees with animation

### Tools You Will Use This Week

| Tool | Purpose | Installation |
|---|---|---|
| `pgbench` | Built-in PostgreSQL load generator | Included in `postgres:16` Docker image |
| `pg_waldump` | Decode WAL segment files | Included in `postgres:16` Docker image |
| `pgAdmin 4` | Query browser + EXPLAIN visualiser | `localhost:5050` after `docker compose up` |
| `Grafana` | SLO dashboards, buffer hit ratio | `localhost:3000` — import dashboard 9628 |
| `pg_buffercache` | Inspect shared_buffers live | `CREATE EXTENSION pg_buffercache` |
| `pageinspect` | Read B-tree page internals | `CREATE EXTENSION pageinspect` |
| `pgstattuple` | Measure table/index bloat | `CREATE EXTENSION pgstattuple` |

### Video Courses Referenced This Week

- **Fundamentals of Database Engineering** (Hussein Nasser, Udemy) — Modules: Intro + DB Fundamentals, B-Trees Deep Dive, WAL & Crash Recovery, Buffer Management
- **CMU 15-721 Advanced Database Systems** (free on YouTube) — Lecture 3: OLTP Indexes II (B-tree variants, latches)

### Next Week Preview

Week 2 introduces:
- **LSM-Trees** (RocksDB) — the alternative to B-trees, used in Kafka Streams state stores
- **MVCC** — `xmin`, `xmax`, `ctid`, visibility rules, dead tuple accumulation
- **Index types beyond B-tree** — GIN (JSONB, arrays), BRIN (time-series, huge tables), partial indexes
- **Query planner deep dive** — join strategies, statistics, `n_distinct`, forcing plans
- **Target:** 10K writes/sec (doubling this week's baseline)

---

> **Commit message for your study notes repo:**
> `feat(week1): PostgreSQL internals — B-tree page layout, WAL write path, buffer pool clock-sweep, 5K TPS baseline`
