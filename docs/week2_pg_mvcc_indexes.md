# Week 2 — MVCC, LSM-Trees, Index Types & Query Planner

> **Phase 1 | Dates: May 25–31 | Target: 10K writes/sec + 80K QPS read**
> **DDIA Ch.3 (Part 2) | Udemy: Storage Engine Internals, MVCC, Index Types, Query Planning**

---

## Table of Contents

1. [Theory — LSM-Trees & SSTables](#1-theory--lsm-trees--sstables)
2. [Theory — MVCC Internals](#2-theory--mvcc-internals)
3. [Theory — Index Types Beyond B-Tree](#3-theory--index-types-beyond-b-tree)
4. [Theory — Query Planner Deep Dive](#4-theory--query-planner-deep-dive)
5. [Theory — Concurrency & Lock Types](#5-theory--concurrency--lock-types)
6. [Infrastructure Changes — Week 2](#6-infrastructure-changes--week-2)
7. [Practice Labs](#7-practice-labs)
8. [Spring Boot Integration](#8-spring-boot-integration)
9. [Key Tradeoffs](#9-key-tradeoffs)
10. [Week 2 Self-Assessment](#10-week-2-self-assessment)
11. [Further Reading & External References](#11-further-reading--external-references)

---

## 1. Theory — LSM-Trees & SSTables

### 1.1 How LSM-Trees Work

DDIA Ch.3 introduces Log-Structured Merge-Trees as the alternative to B-Trees. You will encounter LSM-Trees in Kafka Streams' RocksDB state stores (Phase 3) and ClickHouse (Capstone 4). Understanding the mechanics now pays dividends later.

```
┌─────────────────────────────────────────────────────────────────┐
│                   LSM-Tree Write Path                           │
│                                                                 │
│  WRITE → ┌──────────────┐                                       │
│           │  WAL (Write- │  1. Append to WAL (crash safety)    │
│           │  Ahead Log)  │                                       │
│           └──────┬───────┘                                       │
│                  │                                               │
│           ┌──────▼───────┐                                       │
│           │  MemTable    │  2. Insert into in-memory sorted     │
│           │  (in-memory  │     tree (red-black tree / AVL)      │
│           │  sorted tree)│     All reads check here first       │
│           └──────┬───────┘                                       │
│         (when full ~64MB)│                                       │
│           ┌──────▼───────┐                                       │
│           │  Level 0     │  3. Flush MemTable → SSTable file    │
│           │  SSTable(s)  │     Sorted, immutable, on disk       │
│           │  (immutable) │     Multiple L0 files allowed        │
│           └──────┬───────┘                                       │
│         (compaction)     │                                       │
│           ┌──────▼───────┐                                       │
│           │  Level 1     │  4. Background compaction:           │
│           │  (10× bigger)│     merge-sort L0 → L1               │
│           └──────┬───────┘     remove tombstones                │
│           ┌──────▼───────┐     deduplicate keys                 │
│           │  Level 2     │                                       │
│           │  (100× L0)   │  5. Reads: check MemTable,          │
│           └──────┬───────┘     then L0 (newest first),          │
│           ┌──────▼───────┐     then L1, L2... via Bloom filter  │
│           │  Level N     │                                       │
│           └──────────────┘                                       │
│                                                                  │
│  KEY INSIGHT: Writes are always sequential → fast disk I/O      │
│  COST: Reads may check multiple levels → Bloom filters essential │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 SSTable Structure

```
┌──────────────────────────────────────────────────────────────────┐
│                   SSTable File Layout                            │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Data Block 1                                           │    │
│  │  [key: alice, val: {balance: 1000}]                     │    │
│  │  [key: bob,   val: {balance: 500}]                      │    │
│  │  [key: carol, val: {balance: 2000}]    ← sorted by key  │    │
│  ├─────────────────────────────────────────────────────────┤    │
│  │  Data Block 2 (next 4KB)                                │    │
│  │  [key: dave, ...]                                       │    │
│  │  [key: eve,  ...]                                       │    │
│  ├─────────────────────────────────────────────────────────┤    │
│  │  Index Block                                            │    │
│  │  [alice → block 1 offset 0]                            │    │
│  │  [dave  → block 2 offset 4096]  ← sparse index         │    │
│  ├─────────────────────────────────────────────────────────┤    │
│  │  Bloom Filter                                           │    │
│  │  Probabilistic: "is key in this file?"                  │    │
│  │  False positive rate ~1% → avoids useless reads         │    │
│  ├─────────────────────────────────────────────────────────┤    │
│  │  Footer: index offset, bloom filter offset, magic bytes  │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                  │
│  Kafka Streams: each RocksDB state store is a collection of     │
│  SSTables. topology.describe() shows you which operators have   │
│  state stores attached.                                          │
└──────────────────────────────────────────────────────────────────┘
```

### 1.3 B-Tree vs LSM-Tree — Full Comparison

```
┌────────────────────┬───────────────────────┬───────────────────────┐
│  Property          │  B-Tree (PostgreSQL)  │  LSM-Tree (RocksDB)   │
├────────────────────┼───────────────────────┼───────────────────────┤
│  Write I/O pattern │  Random writes        │  Sequential writes    │
│  Write amp factor  │  2–5×                 │  10–30× (compaction)  │
│  Read I/O pattern  │  1–4 page reads       │  Check N levels       │
│  Read amp factor   │  1–4×                 │  Bloom filter reduces │
│  Space efficiency  │  ~60–80% used         │  ~50% (compaction)    │
│  Crash recovery    │  WAL replay           │  WAL + MemTable dump  │
│  Key lookup        │  O(log N)             │  O(1) amortized       │
│  Range scan        │  Excellent (leaves)   │  Moderate (merge needed│
│  Compaction        │  No background work   │  Significant CPU/IO   │
│  p99 latency       │  Predictable          │  Spikes during compact │
│  Best for          │  OLTP, mixed r/w      │  Write-heavy ingest   │
│  Examples          │  PostgreSQL, MySQL IDB│  RocksDB, LevelDB,    │
│                    │                       │  Cassandra, ClickHouse │
├────────────────────┼───────────────────────┼───────────────────────┤
│  Your usage        │  Ledger, Rides DB,    │  Kafka Streams stores, │
│                    │  Commerce core        │  ClickHouse MergeTree  │
└────────────────────┴───────────────────────┴───────────────────────┘

RocksDB compaction strategy matters:
  Level compaction (default): better read amp, worse write amp
  FIFO compaction: lowest write amp, worst read amp (time-series)
  Universal compaction: balanced (used by ClickHouse-like workloads)
```

### 1.4 Write Amplification Benchmark Lab

```bash
# Benchmark PostgreSQL (B-Tree) insert throughput
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 50 -j 4 -T 120 \
  -f - <<'EOF'
INSERT INTO lab.orders (customer_id, amount, status)
VALUES (:client_id, random()*1000, 'PENDING');
EOF

# Compare with RocksDB in Docker (simple KV benchmark via benchmarks/db_bench)
docker run --rm -it \
  --name rocksdb-bench \
  --memory=2g \
  evolvedbinary/rocksdb:latest \
  db_bench \
    --benchmarks=fillrandom \
    --num=1000000 \
    --threads=8 \
    --value_size=100 \
    --statistics

# Record and compare:
#   PostgreSQL: inserts/sec
#   RocksDB:    write ops/sec
# Observe: RocksDB wins on raw insert throughput
# PostgreSQL wins on read p99 predictability
```

---

## 2. Theory — MVCC Internals

### 2.1 The MVCC Mechanism

PostgreSQL uses Multi-Version Concurrency Control (MVCC) instead of traditional read-write locks. Every row version carries metadata that determines which transactions can see it.

```
┌─────────────────────────────────────────────────────────────────┐
│                  MVCC Row Version Anatomy                       │
│                                                                 │
│  Heap page containing an order row:                             │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  xmin=100  xmax=0    ctid=(0,1)  data: {id:1, amt:500} │   │
│  │  ↑          ↑         ↑                                 │   │
│  │  Txn that   Txn that  Physical    Actual row data       │   │
│  │  inserted   deleted   location:                         │   │
│  │  this row   this row  (page 0,                          │   │
│  │  (visible   (0=still  offset 1)                         │   │
│  │  to txns    alive)                                      │   │
│  │  ≥ 100)                                                 │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  AFTER UPDATE (new version created, old marked dead):           │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  xmin=100  xmax=205  ctid=(0,2)  data: {id:1, amt:500} │   │
│  │            ↑                                            │   │
│  │            Txn 205 updated this row → old ver is dead   │   │
│  │            (but NOT deleted from disk yet)              │   │
│  ├─────────────────────────────────────────────────────────┤   │
│  │  xmin=205  xmax=0    ctid=(0,2)  data: {id:1, amt:999} │   │
│  │  ↑                                                      │   │
│  │  New version created by txn 205                         │   │
│  │  Visible only to txns with xid ≥ 205                   │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  Dead tuples accumulate → table bloat → VACUUM reclaims them   │
│  HOT update: if same page has free space → ctid chain stays    │
│  on same page → index NOT updated (Heap Only Tuple)            │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 Isolation Levels Mapped to MVCC

```
┌─────────────────────────────────────────────────────────────────┐
│              Isolation Level vs MVCC Snapshot                   │
│                                                                 │
│  READ COMMITTED (default):                                      │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Each statement sees a fresh snapshot.                   │  │
│  │  Long transactions can see rows committed after they      │  │
│  │  started — "non-repeatable reads" are possible.          │  │
│  │  Use for: general OLTP where you want latest committed.  │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  REPEATABLE READ (snapshot isolation):                          │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Snapshot taken at transaction START.                    │  │
│  │  Same query returns same rows throughout transaction.    │  │
│  │  Phantom reads prevented. Write skew still possible.     │  │
│  │  Use for: analytical queries needing consistent view.    │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  SERIALIZABLE (SSI — Serializable Snapshot Isolation):          │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Full serializability via predicate locking.             │  │
│  │  May abort transactions on conflict → must retry.        │  │
│  │  Use for: financial ledger where write skew unacceptable. │  │
│  │  Cost: serialization failures + retry overhead.          │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  Key phenomena:                                                 │
│  Dirty read:        READ UNCOMMITTED (not in PG — skip)         │
│  Non-repeatable:    READ COMMITTED allows this                  │
│  Phantom read:      REPEATABLE READ prevents in PG              │
│  Write skew:        Only SERIALIZABLE prevents this             │
└─────────────────────────────────────────────────────────────────┘
```

### 2.3 Dead Tuple Accumulation & VACUUM

```
┌─────────────────────────────────────────────────────────────────┐
│              MVCC Bloat Lifecycle                               │
│                                                                 │
│  1. INSERT row A (xmin=100):                                    │
│     Page [A]  ← 1 live tuple, 0 dead                           │
│                                                                 │
│  2. UPDATE row A (txn 200):                                     │
│     Page [A(dead,xmax=200), A'(live,xmin=200)]                  │
│          ↑ dead tuple — takes disk space                        │
│                                                                 │
│  3. UPDATE again (txn 300):                                     │
│     Page [A(dead), A'(dead,xmax=300), A''(live,xmin=300)]       │
│                                                                 │
│  4. After N updates with no VACUUM:                             │
│     Table balloons: pg_relation_size grows                      │
│     n_dead_tup in pg_stat_user_tables spikes                    │
│     Query slows: sequential scan reads dead rows too            │
│                                                                 │
│  5. VACUUM reclaims dead tuples:                                │
│     Page [A''(live)]  ← free space marked in FSM               │
│     Does NOT shrink file — uses for future inserts             │
│                                                                 │
│  6. VACUUM FULL: shrinks file, acquires AccessExclusiveLock     │
│     → blocks ALL access → use only during maintenance window    │
│                                                                 │
│  Visibility Map:                                                │
│  Bit per page — "all tuples on this page are visible to all     │
│  transactions" → VACUUM and index-only scans use this to skip   │
│  pages that don't need attention.                               │
└─────────────────────────────────────────────────────────────────┘
```

### 2.4 HOT Updates — When Indexes Are Skipped

```sql
-- HOT (Heap Only Tuple) update happens when:
-- 1. The page has free space (fillfactor < 100 leaves space)
-- 2. The updated column is NOT part of any index

-- This table has fillfactor=70 → 30% free space per page
CREATE TABLE lab.accounts (
    account_id BIGSERIAL PRIMARY KEY,
    balance    NUMERIC(20,6) NOT NULL,
    status     VARCHAR(20) NOT NULL DEFAULT 'ACTIVE'
) WITH (fillfactor = 70);

CREATE INDEX idx_accounts_status ON lab.accounts(status);
-- balance is NOT indexed

-- HOT update: updating balance → no index maintenance
UPDATE lab.accounts SET balance = balance - 100 WHERE account_id = 1;
-- PostgreSQL creates new tuple on SAME PAGE, old tuple points to new via ctid chain
-- Index still points to original ctid → chain followed at query time
-- Result: 0 index page writes for balance updates!

-- NON-HOT update: updating status (which IS indexed)
UPDATE lab.accounts SET status = 'FROZEN' WHERE account_id = 1;
-- New page version created, index MUST be updated
-- Generates more WAL + more I/O

-- Observe HOT vs non-HOT:
SELECT n_tup_hot_upd, n_tup_upd
FROM pg_stat_user_tables
WHERE relname = 'accounts';
-- HOT ratio = n_tup_hot_upd / n_tup_upd → aim for > 80%
```

---

## 3. Theory — Index Types Beyond B-Tree

### 3.1 Index Type Comparison

```
┌─────────────────────────────────────────────────────────────────┐
│                PostgreSQL Index Types                           │
├────────────┬───────────────────────────────────────────────────┤
│  B-Tree    │  Default. Equality + range (<, >, BETWEEN,        │
│  (default) │  LIKE 'prefix%'). ORDER BY. NULL handling.        │
│            │  Use for: almost everything OLTP.                 │
├────────────┼───────────────────────────────────────────────────┤
│  GIN       │  Generalized Inverted Index.                      │
│  (JSONB,   │  Indexes containment: @>, ?, ?|, ?&              │
│  arrays,   │  Multiple values per row (tokens, array elements) │
│  full-text)│  Use for: JSONB column queries, pg_trgm full-text │
│            │  Slower to update, faster to search multi-values  │
├────────────┼───────────────────────────────────────────────────┤
│  BRIN      │  Block Range INdex. Stores min/max per block.     │
│  (time-    │  Tiny size (<<1% of table). Lossy — may return   │
│  series,   │  false positives. Best for naturally ordered data. │
│  append)   │  Use for: created_at on ledger_entries, sensor_ts │
│            │  Perfect for partitioned time-series tables.       │
├────────────┼───────────────────────────────────────────────────┤
│  Hash      │  Equality ONLY (=). Faster than B-tree for pure  │
│            │  point lookups but no ordering support.            │
│            │  Use for: lookup tables by exact key.             │
├────────────┼───────────────────────────────────────────────────┤
│  GiST      │  Generalized Search Tree. Extensible. Used by     │
│  (PostGIS) │  PostGIS GEOMETRY/GEOGRAPHY types.                │
│            │  ST_DWithin, ST_Intersects use GIST index.        │
├────────────┼───────────────────────────────────────────────────┤
│  Partial   │  Index subset of rows: WHERE status = 'PENDING'   │
│  Index     │  Tiny index size. Only useful for filtered queries.│
│            │  Use for: hot-path queries on selective predicates │
├────────────┼───────────────────────────────────────────────────┤
│  Covering  │  INCLUDE columns avoid heap fetch.                │
│  Index     │  Index-Only Scan: all data in index.              │
│  (INCLUDE) │  Use for: frequently-read column combos.          │
└────────────┴───────────────────────────────────────────────────┘
```

### 3.2 Index Decision Flow

```
┌─────────────────────────────────────────────────────────────────┐
│              Index Type Selection Decision Tree                 │
│                                                                 │
│  Query predicate type?                                          │
│        │                                                        │
│   ┌────┴─────────────────────────────────────────────┐         │
│   │                   │               │              │         │
│  range/eq           JSONB          geo-point      full-text    │
│   │               containment       distance      search       │
│   │                   │               │              │         │
│  B-Tree            GIN Index       GiST Index    GIN +        │
│   │                                               pg_trgm      │
│   │                                                            │
│   └── column naturally ordered (time-series)?                  │
│                │                                               │
│           YES  │   NO                                          │
│                │                                               │
│            BRIN index     → B-Tree                             │
│            (tiny, fast)                                        │
│                                                                 │
│  Additional questions:                                          │
│  Only query on specific value? → Partial index                 │
│  Avoid heap fetch for hot query? → Covering index (INCLUDE)    │
│  Multiple conditions always together? → Composite B-Tree       │
└─────────────────────────────────────────────────────────────────┘
```

### 3.3 Index Creation Examples for Your Capstones

```sql
-- CAPSTONE 1: Financial Ledger indexes

-- B-Tree on account_id (primary key — automatic)
-- Optimistic lock query: must be fast
CREATE INDEX idx_accounts_version ON lab.accounts(account_id, version);

-- Partial index: only PENDING ledger entries matter for fraud check
CREATE INDEX idx_ledger_pending ON lab.ledger_entries(account_id, created_at)
WHERE entry_type = 'DEBIT';

-- Covering index: avoid heap fetch for balance lookup
CREATE INDEX idx_accounts_balance_cover
ON lab.accounts(account_id)
INCLUDE (balance, currency, status);

-- BRIN: ledger_entries is append-only, created_at is naturally ascending
CREATE INDEX idx_ledger_brin ON lab.ledger_entries
USING BRIN (created_at) WITH (pages_per_range = 32);
-- pages_per_range=32 → each BRIN entry covers 32 × 8KB = 256KB

-- CAPSTONE 2: Ride-Sharing PostGIS
CREATE INDEX rides_pickup_gist ON lab.rides
USING GIST (pickup_location);

-- CAPSTONE 3: Commerce JSONB metadata
ALTER TABLE lab.orders ADD COLUMN metadata JSONB;
CREATE INDEX idx_orders_metadata ON lab.orders USING GIN (metadata);

-- Query: find all orders with specific promotion code in metadata
SELECT * FROM lab.orders
WHERE metadata @> '{"promo_code": "SALE2025"}';

-- Measure index sizes
SELECT
    indexname,
    pg_size_pretty(pg_relation_size(indexname::text)) AS index_size,
    idx_scan, idx_tup_read, idx_tup_fetch
FROM pg_stat_user_indexes
WHERE schemaname = 'lab'
ORDER BY pg_relation_size(indexname::text) DESC;
```

---

## 4. Theory — Query Planner Deep Dive

### 4.1 Planner Node Types

```
┌─────────────────────────────────────────────────────────────────┐
│                PostgreSQL Planner Node Types                    │
│                                                                 │
│  SCAN NODES:                                                    │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Seq Scan:          Read all pages sequentially           │  │
│  │                     Good when: large fraction of table    │  │
│  │                     Bad when: tiny fraction needed        │  │
│  ├──────────────────────────────────────────────────────────┤  │
│  │  Index Scan:        B-tree traversal → heap fetch         │  │
│  │                     Good when: selective, random access   │  │
│  │                     Cost: random_page_cost (default 4.0)  │  │
│  │                     Set to 1.1 on SSDs (NVMe)            │  │
│  ├──────────────────────────────────────────────────────────┤  │
│  │  Index-Only Scan:   B-tree traversal, NO heap fetch       │  │
│  │                     Required: INCLUDE covers all cols     │  │
│  │                     Check: visibility map must be set     │  │
│  ├──────────────────────────────────────────────────────────┤  │
│  │  Bitmap Index Scan: Build bitmap of matching pages        │  │
│  │  + Bitmap Heap Scan Then fetch pages in physical order    │  │
│  │                     Good when: moderate selectivity       │  │
│  │                     Converts random I/O → sequential      │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  JOIN NODES:                                                    │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Nested Loop:       For each outer row, scan inner        │  │
│  │                     Best: small outer + indexed inner     │  │
│  │                     Terrible: large tables, no index      │  │
│  ├──────────────────────────────────────────────────────────┤  │
│  │  Hash Join:         Build hash table of smaller table     │  │
│  │                     Probe with larger table               │  │
│  │                     Best: large unsorted tables           │  │
│  │                     Cost: work_mem for hash table         │  │
│  ├──────────────────────────────────────────────────────────┤  │
│  │  Merge Join:        Both inputs must be sorted            │  │
│  │                     Best: pre-sorted (index scans)        │  │
│  │                     Good for: large + pre-indexed inputs  │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  AGGREGATE NODES:                                               │
│  HashAggregate: GROUP BY using hash table (work_mem)            │
│  GroupAggregate: GROUP BY on pre-sorted input                   │
└─────────────────────────────────────────────────────────────────┘
```

### 4.2 Reading EXPLAIN BUFFERS

```sql
-- Full EXPLAIN with all diagnostics
EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
SELECT
    a.account_id,
    a.balance,
    COUNT(le.entry_id) AS entry_count
FROM lab.accounts a
JOIN lab.ledger_entries le ON a.account_id = le.account_id
WHERE le.created_at >= now() - INTERVAL '7 days'
  AND a.status = 'ACTIVE'
GROUP BY a.account_id, a.balance;

/* Sample output to understand:

Hash Join  (cost=15234.00..89234.00 rows=5000 width=40)
           (actual time=234.123..456.789 rows=4987 loops=1)
  ↑ cost: startup..total    ↑ actual: startup..total    ↑ actual rows

  Buffers: shared hit=12345 read=678 dirtied=0 written=0
  ↑ hit: from shared_buffers  ↑ read: from disk (BAD if high)

  ->  Bitmap Heap Scan on ledger_entries
        Recheck Cond: (created_at >= (now() - '7 days'))
        Rows Removed by Recheck: 234   ← lossy bitmap, rechecked
        Buffers: shared hit=8901 read=456
        ->  Bitmap Index Scan on idx_ledger_brin
              Index Cond: (created_at >= ...)
              Buffers: shared hit=5

  ->  Hash  (cost=890.00..890.00 rows=50000)
        Buckets: 65536  Batches: 1  Memory Usage: 8234kB
        ↑ Batches > 1 → hash spilled to disk → increase work_mem
        ->  Seq Scan on accounts
              Filter: (status = 'ACTIVE')
              Rows Removed by Filter: 2314

Planning Time: 1.234 ms
Execution Time: 456.789 ms
*/

-- Key things to fix when you see them:
-- 1. Batches > 1 → increase work_mem or add better index
-- 2. Rows Removed by Filter >> actual rows → add partial index
-- 3. shared read >> shared hit → tune shared_buffers
-- 4. actual rows >> estimated rows → run ANALYZE, increase statistics
```

### 4.3 Statistics Tuning

```sql
-- PostgreSQL collects statistics per column for the planner
-- Default: 100 most common values + histogram

-- If planner is making bad estimates, increase statistics target
ALTER TABLE lab.orders
    ALTER COLUMN customer_id SET STATISTICS 500;

ALTER TABLE lab.ledger_entries
    ALTER COLUMN account_id SET STATISTICS 500;

ANALYZE lab.orders;
ANALYZE lab.ledger_entries;

-- Check current statistics
SELECT
    attname AS column,
    n_distinct,
    correlation,  -- 1.0 = perfectly ordered, 0.0 = random
    array_length(most_common_vals, 1) AS mcv_count
FROM pg_stats
WHERE tablename = 'orders'
ORDER BY attname;

-- correlation ≈ 1.0 → BRIN works well
-- correlation ≈ 0.0 → B-Tree index needed
-- n_distinct = -0.3 → 30% unique (negative = fraction of rows)

-- Force plan and compare (temporary diagnostic only):
SET enable_hashjoin = off;
EXPLAIN ANALYZE SELECT ...;
SET enable_hashjoin = on;  -- always reset!
```

---

## 5. Theory — Concurrency & Lock Types

### 5.1 Lock Hierarchy

```
┌─────────────────────────────────────────────────────────────────┐
│              PostgreSQL Lock Hierarchy                          │
│                                                                 │
│  Table-level locks (coarser):                                   │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  AccessShareLock         → SELECT acquires this           │  │
│  │  RowShareLock            → SELECT FOR UPDATE/SHARE        │  │
│  │  RowExclusiveLock        → INSERT, UPDATE, DELETE         │  │
│  │  ShareLock               → CREATE INDEX (non-concurrent)  │  │
│  │  AccessExclusiveLock     → ALTER TABLE, DROP, VACUUM FULL │  │
│  │                            Blocks ALL other access!       │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  Row-level locks (finer):                                       │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  For Share: SELECT FOR SHARE                              │  │
│  │  For No Key Update: UPDATE (non-key columns)              │  │
│  │  For Update: SELECT FOR UPDATE (exclusive row lock)       │  │
│  │  For Key Share: Referenced by FK constraints              │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  SELECT FOR UPDATE SKIP LOCKED — queue processing pattern:      │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Multiple consumers pulling work items concurrently.     │  │
│  │  SKIP LOCKED → worker skips rows locked by others.       │  │
│  │  No waiting, no deadlock, natural load distribution.     │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  Deadlock:                                                      │
│  Txn A locks row 1, waits for row 2                            │
│  Txn B locks row 2, waits for row 1                            │
│  PostgreSQL detects cycle → aborts younger transaction          │
│  Always acquire locks in consistent order to prevent!           │
└─────────────────────────────────────────────────────────────────┘
```

### 5.2 Queue Pattern with SKIP LOCKED

```sql
-- Outbox table as a processing queue
CREATE TABLE lab.outbox_events (
    event_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50) NOT NULL,
    aggregate_id    UUID NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         JSONB NOT NULL,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts        INT NOT NULL DEFAULT 0
);

CREATE INDEX idx_outbox_pending ON lab.outbox_events(created_at)
    WHERE status = 'PENDING';

-- Consumer (multiple workers can run this concurrently)
BEGIN;
WITH batch AS (
    SELECT event_id FROM lab.outbox_events
    WHERE status = 'PENDING'
    ORDER BY created_at
    LIMIT 50
    FOR UPDATE SKIP LOCKED   -- each worker gets its own non-overlapping batch
)
UPDATE lab.outbox_events
SET status = 'PROCESSING', attempts = attempts + 1
WHERE event_id IN (SELECT event_id FROM batch)
RETURNING *;
-- Process returned rows...
COMMIT;
```

---

## 6. Infrastructure Changes — Week 2

### 6.1 Add RocksDB Container for Benchmark

Add to your Week 2 Docker Compose:

```yaml
# Append to week1/docker/docker-compose.yml or create week2/docker/docker-compose.yml

  # ─────────────────────────────────────────────────────────────
  # RocksDB benchmark via db_bench
  # ─────────────────────────────────────────────────────────────
  rocksdb:
    image: evolvedbinary/rocksdb:latest
    container_name: rocksdb-bench
    networks: [ddia-net]
    command: sleep infinity   # keep running for manual benchmark runs
    deploy:
      resources:
        limits:
          memory: 2G

  # ─────────────────────────────────────────────────────────────
  # pgBadger — PostgreSQL log analyzer
  # ─────────────────────────────────────────────────────────────
  pgbadger:
    image: pgbadger/pgbadger:latest
    container_name: pgbadger
    networks: [ddia-net]
    volumes:
      - pg_data:/var/lib/postgresql/data:ro
      - ./pgbadger-output:/output
    ports:
      - "8080:8080"
```

### 6.2 Enable Query Logging for pgBadger

Add to PostgreSQL command in docker-compose:

```yaml
    command: >
      postgres
        # ... existing flags ...
        -c log_min_duration_statement=50
        -c log_line_prefix='%t [%p]: [%l-1] user=%u,db=%d,app=%a,client=%h '
        -c log_checkpoints=on
        -c log_lock_waits=on
        -c log_temp_files=0
        -c log_autovacuum_min_duration=0
        -c log_error_verbosity=default
```

---

## 7. Practice Labs

### Lab 2.1 — MVCC Observation (Day 1 — May 25)

```sql
docker exec -it pg-primary psql -U ddia -d labdb

-- ① See system columns — xmin, xmax, ctid
SELECT xmin, xmax, ctid, order_id, amount, status
FROM lab.orders
WHERE order_id <= 5;

-- ② Open two sessions and observe MVCC in action

-- SESSION 1:
BEGIN;
SELECT txid_current();  -- note your transaction ID: e.g., 502

-- SESSION 2 (open second terminal):
-- docker exec -it pg-primary psql -U ddia -d labdb
BEGIN;
SELECT txid_current();  -- different ID: e.g., 503
UPDATE lab.orders SET amount = 9999 WHERE order_id = 1;
COMMIT;

-- Back in SESSION 1 (READ COMMITTED):
SELECT amount FROM lab.orders WHERE order_id = 1;
-- Sees 9999 (new committed value) — READ COMMITTED sees latest committed

-- Try REPEATABLE READ:
-- SESSION 1:
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
BEGIN;
SELECT amount FROM lab.orders WHERE order_id = 1;  -- sees old value

-- SESSION 2: update and commit again

-- SESSION 1: same query
SELECT amount FROM lab.orders WHERE order_id = 1;  -- STILL sees old value
COMMIT;

-- ③ Generate dead tuples and observe bloat
INSERT INTO lab.orders (customer_id, amount, status)
SELECT (random()*1000)::int, random()*1000, 'PENDING'
FROM generate_series(1, 100000);

-- Disable autovacuum for observation
ALTER TABLE lab.orders SET (autovacuum_enabled = false);

-- Run 50K updates (generates 50K dead tuples)
UPDATE lab.orders SET status = 'COMPLETED'
WHERE order_id IN (SELECT order_id FROM lab.orders LIMIT 50000);

-- Check dead tuples
SELECT
    relname,
    n_live_tup,
    n_dead_tup,
    round(n_dead_tup * 100.0 / nullif(n_live_tup + n_dead_tup, 0), 1) AS dead_pct,
    pg_size_pretty(pg_relation_size(relid)) AS table_size
FROM pg_stat_user_tables
WHERE relname = 'orders';

-- Run VACUUM VERBOSE and observe
VACUUM VERBOSE lab.orders;

-- Re-enable autovacuum
ALTER TABLE lab.orders SET (autovacuum_enabled = true);
```

---

### Lab 2.2 — Index Comparison (Day 2 — May 27)

```sql
-- ① Create test tables with JSONB for GIN demo
ALTER TABLE lab.orders ADD COLUMN IF NOT EXISTS metadata JSONB;

-- Update some rows with metadata
UPDATE lab.orders
SET metadata = jsonb_build_object(
    'promo_code', (ARRAY['SALE10','SAVE20','VIP30'])[floor(random()*3+1)],
    'channel', (ARRAY['web','mobile','pos'])[floor(random()*3+1)],
    'tags', ARRAY['urgent','express']
)
WHERE order_id % 3 = 0;

-- ② Create all index types and compare sizes + plans

-- B-Tree (default)
CREATE INDEX idx_orders_customer_btree ON lab.orders(customer_id);

-- GIN on JSONB
CREATE INDEX idx_orders_metadata_gin ON lab.orders USING GIN (metadata);

-- BRIN on created_at (good fit — append-mostly, naturally ordered)
CREATE INDEX idx_orders_created_brin ON lab.orders USING BRIN (created_at)
    WITH (pages_per_range = 64);

-- Partial index: only PENDING status
CREATE INDEX idx_orders_pending_partial ON lab.orders(created_at, customer_id)
    WHERE status = 'PENDING';

-- Covering index: avoid heap fetch for common lookup
CREATE INDEX idx_orders_cover ON lab.orders(customer_id)
    INCLUDE (amount, status, created_at);

-- ③ Compare sizes
SELECT
    indexname,
    pg_size_pretty(pg_relation_size(indexname::text)) AS size,
    idx_scan AS times_used
FROM pg_stat_user_indexes
WHERE schemaname = 'lab' AND tablename = 'orders'
ORDER BY pg_relation_size(indexname::text) DESC;

-- ④ Force specific plans and compare actual execution time

-- Sequential scan (baseline)
SET enable_indexscan = off; SET enable_bitmapscan = off;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM lab.orders WHERE customer_id = 42;
RESET enable_indexscan; RESET enable_bitmapscan;

-- B-Tree index scan
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM lab.orders WHERE customer_id = 42;

-- Index-Only scan (should use covering index)
EXPLAIN (ANALYZE, BUFFERS)
SELECT customer_id, amount, status FROM lab.orders WHERE customer_id = 42;

-- GIN: JSONB containment
EXPLAIN (ANALYZE, BUFFERS)
SELECT order_id FROM lab.orders WHERE metadata @> '{"promo_code": "SALE10"}';

-- BRIN: time range scan
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders
WHERE created_at >= now() - INTERVAL '30 days';

-- Partial index: should be tiny, fast
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders WHERE status = 'PENDING';
-- Should use idx_orders_pending_partial if planner chooses
```

---

### Lab 2.3 — Query Planner Statistics Tuning (Day 3 — May 29)

```sql
-- ① Trigger a bad plan via stale statistics
CREATE TABLE lab.skewed_data AS
SELECT
    CASE WHEN i <= 990000 THEN 'COMMON'
         WHEN i <= 999000 THEN 'RARE'
         ELSE 'VERY_RARE' END AS category,
    i AS value
FROM generate_series(1, 1000000) i;

CREATE INDEX idx_skewed_cat ON lab.skewed_data(category);

-- Bad statistics: planner doesn't know distribution
EXPLAIN ANALYZE
SELECT count(*) FROM lab.skewed_data WHERE category = 'VERY_RARE';
-- Might choose seq scan or index scan

-- Update statistics
ANALYZE lab.skewed_data;

-- Better statistics with higher target
ALTER TABLE lab.skewed_data ALTER COLUMN category SET STATISTICS 500;
ANALYZE lab.skewed_data;

-- Check what planner now knows
SELECT attname, n_distinct, most_common_vals, most_common_freqs
FROM pg_stats
WHERE tablename = 'skewed_data' AND attname = 'category';

-- ② Demonstrate join strategy switching
CREATE TABLE lab.small_lookup (id INT PRIMARY KEY, name VARCHAR(50));
INSERT INTO lab.small_lookup SELECT i, 'name_' || i FROM generate_series(1, 100) i;

-- Should use Nested Loop (small table on inner side with index)
EXPLAIN ANALYZE
SELECT o.order_id, sl.name
FROM lab.orders o
JOIN lab.small_lookup sl ON o.customer_id = sl.id
LIMIT 100;

-- Force Hash Join to compare
SET enable_nestloop = off;
EXPLAIN ANALYZE
SELECT o.order_id, sl.name
FROM lab.orders o
JOIN lab.small_lookup sl ON o.customer_id = sl.id
LIMIT 100;
RESET enable_nestloop;

-- ③ Observe Merge Join (both sorted)
EXPLAIN ANALYZE
SELECT a.account_id, o.order_id
FROM lab.accounts a
JOIN lab.orders o ON a.account_id = o.customer_id
ORDER BY a.account_id;
-- Sort on both sides → planner may choose Merge Join
```

---

### Lab 2.4 — 10K Writes/sec + 80K QPS Read Benchmark (Day 4 — May 31)

```bash
# ① Write benchmark: 10K TPS target
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 100 -j 8 -T 180 -r \
  2>&1 | tee /tmp/pgbench_week2_10k.txt

docker cp pg-primary:/tmp/pgbench_week2_10k.txt \
  C:\ddia-study\week2\results\benchmark_10k_tps.txt

# ② Read benchmark: 80K QPS on read replica
# (Week 3 will have actual replica; use primary for now with read-only queries)

# Create k6 read test
cat > C:\ddia-study\week2\scripts\read_benchmark.js << 'EOF'
import http from 'k6/http';
import { check } from 'k6';

export let options = {
  stages: [
    { duration: '30s', target: 500  },   // ramp up
    { duration: '2m',  target: 2000 },   // sustained
    { duration: '30s', target: 0    },   // ramp down
  ],
  thresholds: {
    http_req_duration: ['p(99)<50'],     // p99 < 50ms
    http_req_failed:   ['<0.001'],       // < 0.1% errors
  },
};

export default function () {
  const account_id = Math.floor(Math.random() * 1000000) + 1;
  const res = http.get(`http://localhost:8080/api/accounts/${account_id}`);
  check(res, { 'status 200': (r) => r.status === 200 });
}
EOF

# Run k6
k6 run C:\ddia-study\week2\scripts\read_benchmark.js \
  --out json=C:\ddia-study\week2\results\k6_read_report.json
```

---

## 8. Spring Boot Integration

### 8.1 MVCC-Aware Optimistic Locking

```java
// Account entity with optimistic lock version column
@Entity
@Table(name = "accounts", schema = "lab")
public class Account {

    @Id
    private UUID accountId;

    @Column(nullable = false, precision = 20, scale = 6)
    private BigDecimal balance;

    // Maps directly to PostgreSQL version column — MVCC optimistic lock
    @Version
    @Column(nullable = false)
    private Long version;

    @Column(nullable = false, length = 20)
    private String status;
}

// Service: retry on OptimisticLockException (serialization failure)
@Service
@Slf4j
public class PaymentService {

    private static final int MAX_RETRIES = 3;

    @Retryable(
        value = OptimisticLockingFailureException.class,
        maxAttempts = MAX_RETRIES,
        backoff = @Backoff(delay = 50, multiplier = 2, maxDelay = 500)
    )
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public PaymentResult debitAccount(UUID accountId,
                                       BigDecimal amount,
                                       UUID idempotencyKey) {

        // Check idempotency first — BEFORE acquiring any lock
        if (paymentRepository.existsByIdempotencyKey(idempotencyKey)) {
            return paymentRepository.findByIdempotencyKey(idempotencyKey);
        }

        Account account = accountRepository.findById(accountId)
            .orElseThrow(() -> new AccountNotFoundException(accountId));

        if (account.getBalance().compareTo(amount) < 0) {
            throw new InsufficientFundsException(accountId, amount);
        }

        account.setBalance(account.getBalance().subtract(amount));
        // version increments automatically — if concurrent update changed it,
        // Hibernate throws OptimisticLockingFailureException → @Retryable triggers

        accountRepository.save(account);
        // ... create ledger entry, publish outbox event
    }

    @Recover
    public PaymentResult handleOptimisticLockFailure(
            OptimisticLockingFailureException ex,
            UUID accountId, BigDecimal amount, UUID idempotencyKey) {
        log.error("Max retries exceeded for account {}", accountId);
        throw new PaymentConflictException("Concurrent modification — please retry");
    }
}
```

### 8.2 SELECT FOR UPDATE SKIP LOCKED Outbox Processor

```java
// JPA repository with native SKIP LOCKED query
@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    @Query(value = """
        SELECT *
        FROM lab.outbox_events
        WHERE status = 'PENDING'
        ORDER BY created_at
        LIMIT :batchSize
        FOR UPDATE SKIP LOCKED
        """, nativeQuery = true)
    List<OutboxEvent> claimBatch(@Param("batchSize") int batchSize);
}

@Service
@Slf4j
public class OutboxProcessor {

    @Scheduled(fixedDelay = 100)  // poll every 100ms
    @Transactional
    public void processBatch() {
        List<OutboxEvent> batch = outboxRepo.claimBatch(50);
        if (batch.isEmpty()) return;

        batch.forEach(event -> {
            try {
                kafkaTemplate.send(event.getTopicName(),
                    event.getAggregateId().toString(),
                    event.getPayload());
                event.setStatus("PUBLISHED");
                event.setPublishedAt(Instant.now());
            } catch (Exception e) {
                event.setStatus("FAILED");
                event.setAttempts(event.getAttempts() + 1);
                log.error("Failed to publish event {}", event.getEventId(), e);
            }
        });

        outboxRepo.saveAll(batch);
    }
}
```

---

## 9. Key Tradeoffs

**LSM-Tree write throughput vs read latency predictability.** LSM wins on bulk ingest (100K sensor events/sec in Capstone 4 uses ClickHouse MergeTree). B-Tree wins on p99 read latency for OLTP (Capstone 1 requires < 40ms p99). Never use LSM for financial ledger — compaction spikes cause latency outliers at exactly the wrong moments.

**MVCC dead tuple cost vs locking cost.** MVCC avoids read-write contention (readers never block writers) at the cost of disk bloat from dead tuples. For update-heavy tables, tune `autovacuum_vacuum_scale_factor=0.01` (vacuum when 1% of rows are dead) rather than the default 20%. For `ledger_entries` (append-only), autovacuum barely runs — correct.

**GIN vs B-Tree for JSONB.** GIN is essential for JSONB containment (`@>`). B-Tree on JSONB fails for containment — it can only index extracted scalar fields (`(metadata->>'promo_code')`). GIN indexes are 2–5× larger and slower to update. Only add GIN if JSONB containment is on your hot query path.

**BRIN vs B-Tree for time-series.** BRIN on `created_at` of `ledger_entries` is ~200 bytes vs 50MB B-Tree for 10M rows. BRIN is lossy (returns extra rows, rechecked by heap scan). For time-range queries covering >0.1% of the table, BRIN wins. For point-in-time lookups of specific timestamps, B-Tree wins. Your ledger uses BRIN for range queries + B-Tree on `account_id` for lookups.

**Covering indexes vs extra heap fetches.** Every heap fetch is a random I/O (~4ms on spinning disk, ~0.1ms NVMe). For hot queries that run millions of times/day, adding INCLUDE columns to avoid heap fetch can eliminate gigabytes of I/O. Cost: extra storage + slower writes. Benchmark before adding — only worth it for provably hot paths.

---

## 10. Week 2 Self-Assessment

1. You have a table with 10M rows. After 5M updates with autovacuum disabled, `n_dead_tup = 5,000,000`. The table size doubled. You run `VACUUM`. The table size does not shrink. Why, and what do you do next?

2. An UPDATE on `accounts.balance` generates HOT updates. An UPDATE on `accounts.status` does not. Why? What physical conditions are required for HOT to apply?

3. Your EXPLAIN shows `Bitmap Heap Scan` with `Batches: 4` on the Hash Join. What does this mean, and what configuration change fixes it?

4. A colleague adds a GIN index on every JSONB column "just in case." What are the concrete costs of this decision at 20K TPS?

5. Write the SQL and Java code to implement a distributed queue with 8 concurrent workers using `SELECT FOR UPDATE SKIP LOCKED`. Why can't you use a regular `SELECT ... FOR UPDATE`?

6. Explain xmin, xmax, and ctid for a row that has been updated twice. Which row version does a `READ COMMITTED` transaction started before the second update see?

7. When would you choose `REPEATABLE READ` over `READ COMMITTED` for a financial ledger query?

---

## 11. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.3 pp.76–79 | SSTables and LSM-Trees |
| Ch.3 pp.83–85 | B-Tree vs LSM-Tree comparison |
| Ch.7 pp.233–251 | Isolation levels, MVCC, lost updates, write skew |
| Ch.7 pp.261–266 | Serializable Snapshot Isolation (SSI) |

### Deep-Dive Resources

- **"The Internals of PostgreSQL" — Chapter 5 (MVCC)** — Hironobu Suzuki (interdb.jp) — xmin/xmax/ctid with visual page diagrams
- **"PostgreSQL MVCC Unmasked"** — Egor Rogov (habr.com/en/post/490228) — step-by-step visibility rule derivation
- **"PostgreSQL Index Internals"** — Nikolay Samokhvalov — all index types benchmarked
- **"Understanding EXPLAIN"** — Depesz blog (explain.depesz.com) — paste your EXPLAIN output for instant annotation
- **RocksDB Internals** — github.com/facebook/rocksdb/wiki — MemTable, SSTable, compaction styles
- **CMU 15-445 Lecture 8** — Tree Indexes II — Bayer/McCreight original B-Tree paper discussion

### Tools for This Week

| Tool | Use | URL |
|---|---|---|
| explain.depesz.com | Paste EXPLAIN output, get annotated visual | https://explain.depesz.com |
| pgBadger | Analyze PostgreSQL log for slow queries | localhost:8080 (after lab setup) |
| pg_activity | Top-like monitor for running queries | `pip install pg_activity` |
| k6 | API load test for 80K QPS | https://k6.io |

### Next Week Preview

Week 3 covers **Replication** (DDIA Ch.5): setting up a Patroni HA cluster with etcd, observing LSN replication lag under load, triggering manual Patroni switchover with 0 data loss verification, and deep-diving into isolation levels with concurrent transaction demos. Target: primary + 2 replicas in Docker, Patroni leader election visible in etcd.
