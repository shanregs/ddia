# Week 4 — Partitioning, VACUUM & Phase 1 Benchmark Sprint

> **Phase 1 | Dates: Jun 7–13 | Target: 20K TPS write / 80K QPS read**
> **DDIA Ch.6 — Partitioning | Udemy: Partitioning, VACUUM & Autovacuum**

---

## Table of Contents

1. [Theory — DDIA Ch.6: Partitioning](#1-theory--ddia-ch6-partitioning)
2. [Theory — VACUUM & Autovacuum Internals](#2-theory--vacuum--autovacuum-internals)
3. [Theory — Phase 1 Tuning Synthesis](#3-theory--phase-1-tuning-synthesis)
4. [Infrastructure — Partition Setup](#4-infrastructure--partition-setup)
5. [Practice Labs](#5-practice-labs)
6. [Phase 1 Benchmark Sprint](#6-phase-1-benchmark-sprint)
7. [Spring Boot Integration](#7-spring-boot-integration)
8. [Key Tradeoffs](#8-key-tradeoffs)
9. [Week 4 Self-Assessment](#9-week-4-self-assessment)
10. [Further Reading & External References](#10-further-reading--external-references)

---

## 1. Theory — DDIA Ch.6: Partitioning

### 1.1 Why Partitioning?

```
┌─────────────────────────────────────────────────────────────────┐
│                   Partitioning Rationale                        │
│                                                                 │
│  Single 100M-row table problems:                                │
│  ├── Seq scan: reads all 100M rows regardless of filter        │
│  ├── VACUUM: scans entire table — takes hours                  │
│  ├── Index bloat: huge B-tree → slow splits                    │
│  └── Backup: must snapshot entire table atomically             │
│                                                                 │
│  Partitioned table solution:                                    │
│  ├── Query with partition key → ONLY relevant partition read   │
│  ├── VACUUM: per-partition, can run in parallel                │
│  ├── DROP old partition: instant (drops file), vs DELETE slow  │
│  └── Attach/detach: add new partition without table lock       │
│                                                                 │
│  PostgreSQL declarative partitioning (v10+):                   │
│  CREATE TABLE parent PARTITION BY [RANGE|HASH|LIST] (col)      │
│  CREATE TABLE child PARTITION OF parent FOR VALUES ...          │
│  Rows routed automatically by partition key                    │
│  Each child is an independent table with its own indexes       │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 Partition Types Comparison

```
┌─────────────────────────────────────────────────────────────────┐
│            PostgreSQL Partition Strategies                      │
├─────────────────┬───────────────────────────────────────────────┤
│  RANGE          │  Best for time-series, sequential keys        │
│                 │  CREATE TABLE orders_2025_06                  │
│                 │    PARTITION OF orders                        │
│                 │    FOR VALUES FROM ('2025-06-01')             │
│                 │              TO   ('2025-07-01');             │
│                 │  Operations: drop old months (instant)        │
│                 │  Hot spot risk: latest partition gets all     │
│                 │  writes → use with BRIN index                 │
├─────────────────┼───────────────────────────────────────────────┤
│  HASH           │  Best for even distribution, no time skew    │
│                 │  CREATE TABLE accounts_0                      │
│                 │    PARTITION OF accounts                      │
│                 │    FOR VALUES WITH (MODULUS 8, REMAINDER 0); │
│                 │  8 partitions → writes spread across all     │
│                 │  No hot partition (with good key choice)     │
│                 │  Con: cannot drop old partitions by time     │
├─────────────────┼───────────────────────────────────────────────┤
│  LIST           │  Best for categorical, low-cardinality keys  │
│                 │  CREATE TABLE orders_region_asia             │
│                 │    PARTITION OF orders                        │
│                 │    FOR VALUES IN ('ASIA_PACIFIC');            │
│                 │  Good for: multi-tenant, regional sharding   │
└─────────────────┴───────────────────────────────────────────────┘

Your Capstone schemas:
  accounts      → HASH by account_id (8 partitions, even write spread)
  ledger_entries → RANGE by created_at (monthly, easy old-data purge)
  orders        → RANGE by created_at (Capstone 3)
  sensor_events → RANGE by timestamp monthly (Capstone 4)
```

### 1.3 Partition Pruning

```sql
-- Partition pruning: planner reads only relevant partitions
-- MUST include partition key in WHERE clause

-- Without pruning (reads ALL partitions — BAD):
EXPLAIN SELECT count(*) FROM ledger_entries
WHERE account_id = 'some-uuid';
-- Seq Scan on each of 12 monthly partitions

-- WITH pruning (reads only needed partition — GOOD):
EXPLAIN SELECT count(*) FROM ledger_entries
WHERE account_id = 'some-uuid'
  AND created_at >= '2025-06-01'   -- ← partition key in filter
  AND created_at <  '2025-07-01';
-- Seq Scan on ledger_entries_2025_06 ONLY

-- For HASH partitions — equality on key enables pruning:
EXPLAIN SELECT * FROM accounts WHERE account_id = 'some-uuid';
-- Index Scan on accounts_3 ONLY (MODULUS 8, account routes to partition 3)

-- Verify pruning in EXPLAIN output:
-- "Partitions Pruned: ..." line shows how many were eliminated
-- "Subplans Removed: N" = N partitions not read
```

### 1.4 Hot-Spot Avoidance

```
┌─────────────────────────────────────────────────────────────────┐
│                   Hot Spot Patterns & Fixes                     │
│                                                                 │
│  HOT SPOT 1: Sequential key (BIGSERIAL) with range partition    │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Problem: all inserts go to partition-of-current-month   │  │
│  │  Fix: use HASH partitioning for write-heavy tables       │  │
│  │  OR: BRIN index (designed for sequential inserts)        │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  HOT SPOT 2: High-value customer accounts                       │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Problem: 1 account_id → 80% of all ledger writes       │  │
│  │  Fix: HASH partition distributes by account_id hash     │  │
│  │  Spread: different account IDs → different partitions   │  │
│  │  Still a problem at row level → optimistic locking       │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  HOT SPOT 3: Kafka partition skew (discussed in Phase 3)       │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Problem: device_id key → 90% traffic on partition 7    │  │
│  │  Fix: salt key = device_id + "_" + (seq % 4)           │  │
│  │  Deduplication: Kafka Streams merges salted sub-streams │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

---

## 2. Theory — VACUUM & Autovacuum Internals

### 2.1 VACUUM Mechanics

```
┌─────────────────────────────────────────────────────────────────┐
│                  VACUUM Operation Flow                          │
│                                                                 │
│  Phase 1: Scan heap for dead tuples                             │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Read each page → identify dead tuples (xmax not 0       │  │
│  │  AND xmax committed AND no active txn can see them)      │  │
│  │  Build TID (tuple ID) list of dead tuples in memory      │  │
│  │  Buffer: maintenance_work_mem (default 64MB)             │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  Phase 2: Update indexes                                        │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Scan each index for entries pointing to dead tuples     │  │
│  │  Remove dead index entries                               │  │
│  │  Most expensive phase — proportional to index size       │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  Phase 3: Reclaim heap                                          │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Remove dead tuples from heap pages                      │  │
│  │  Mark freed space in Free Space Map (FSM)                │  │
│  │  Update Visibility Map (all-visible bit per page)        │  │
│  │  Does NOT shrink the table file                          │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  Phase 4: Update statistics                                     │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Update pg_class.relpages, reltuples                     │  │
│  │  Advance OID (object ID) freeze threshold                │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  VACUUM vs VACUUM FULL:                                         │
│  VACUUM:      concurrent (no exclusive lock), reclaims FSM space│
│  VACUUM FULL: rewrites entire table (exclusive lock), shrinks   │
│               file, reclaims disk — use only in maint window    │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 Autovacuum Tuning

```
┌─────────────────────────────────────────────────────────────────┐
│              Autovacuum Trigger Formula                         │
│                                                                 │
│  Autovacuum triggers VACUUM when:                               │
│                                                                 │
│  n_dead_tup > autovacuum_vacuum_threshold                        │
│             + autovacuum_vacuum_scale_factor × n_live_tup        │
│                                                                 │
│  Default values:                                                 │
│    autovacuum_vacuum_threshold     = 50       (absolute)         │
│    autovacuum_vacuum_scale_factor  = 0.2      (20% of live tup) │
│                                                                 │
│  Example: table with 1M live rows:                             │
│    Trigger at: 50 + (0.2 × 1,000,000) = 200,050 dead tuples   │
│    = 20% bloat before vacuum! Too high for high-traffic tables  │
│                                                                 │
│  RECOMMENDED for high-traffic tables:                           │
│    autovacuum_vacuum_scale_factor  = 0.01    (1%)               │
│    autovacuum_vacuum_threshold     = 1000                       │
│    → Triggers at 1000 + (0.01 × 1M) = 11,000 dead tuples      │
│    = 1% bloat maximum — much healthier                          │
│                                                                 │
│  Per-table override:                                            │
│  ALTER TABLE lab.accounts                                       │
│    SET (autovacuum_vacuum_scale_factor = 0.01,                  │
│         autovacuum_analyze_scale_factor = 0.005,               │
│         autovacuum_vacuum_cost_delay = 2);  ← less throttling  │
└─────────────────────────────────────────────────────────────────┘
```

### 2.3 Transaction ID Wraparound — The Silent Killer

```
┌─────────────────────────────────────────────────────────────────┐
│              XID Wraparound — Critical Understanding            │
│                                                                 │
│  PostgreSQL uses 32-bit transaction IDs (XIDs).                │
│  Max XIDs: ~4.3 billion                                         │
│                                                                 │
│  Problem:                                                       │
│  XID wraps from 4.3B → 0 → these old rows suddenly look       │
│  "in the future" — invisible to new transactions!              │
│  Entire database goes read-only: "database not accepting       │
│  commands to avoid wraparound data loss"                        │
│  (This has taken down production databases.)                   │
│                                                                 │
│  SOLUTION: VACUUM FREEZE                                        │
│  Replaces xmin of old tuples with special "frozen" marker      │
│  Frozen rows are visible to ALL transactions regardless of XID │
│                                                                 │
│  autovacuum triggers freeze when:                               │
│  age(relfrozenxid) > vacuum_freeze_table_age (default 150M)    │
│                                                                 │
│  MONITOR XID AGE:                                               │
│  SELECT                                                         │
│      relname,                                                   │
│      age(relfrozenxid) AS xid_age,                             │
│      2000000000 - age(relfrozenxid) AS xid_remaining          │
│  FROM pg_class                                                  │
│  WHERE relkind = 'r'                                            │
│  ORDER BY xid_age DESC                                          │
│  LIMIT 10;                                                      │
│                                                                 │
│  Alert threshold: age > 1 billion (halfway to wraparound)      │
│  Action: manual VACUUM FREEZE in maintenance window            │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Theory — Phase 1 Tuning Synthesis

### 3.1 PostgreSQL Tuning Reference Card

```
┌──────────────────────┬──────────────────────┬─────────────────────┐
│  Parameter           │  Your Value          │  Rule of Thumb      │
├──────────────────────┼──────────────────────┼─────────────────────┤
│  shared_buffers      │  2GB (container)     │  25% RAM (dedicated)│
│  effective_cache_size│  6GB                 │  75% RAM (hint only)│
│  work_mem            │  64MB                │  RAM/max_connections │
│  maintenance_work_mem│  512MB               │  RAM/16 or higher   │
│  wal_buffers         │  64MB                │  1/32 shared_buffers│
│  checkpoint_target   │  0.9                 │  Always 0.9         │
│  random_page_cost    │  1.1                 │  1.1 NVMe, 4.0 HDD  │
│  seq_page_cost       │  1.0                 │  Always 1.0         │
│  autovacuum_vac_sf   │  0.01 (hot tables)  │  Lower = more vacuum │
│  autovacuum_ana_sf   │  0.005 (hot tables) │  Keep stats fresh   │
│  max_connections     │  200                 │  Use PgBouncer >200 │
│  max_wal_senders     │  10                  │  ≥ replica count    │
│  max_repl_slots      │  10                  │  ≥ connector count  │
│  wal_level           │  logical             │  logical for Debezium│
│  synchronous_commit  │  on (ledger)         │  off = 200ms risk   │
└──────────────────────┴──────────────────────┴─────────────────────┘
```

---

## 4. Infrastructure — Partition Setup

### 4.1 Full Capstone 1 Schema with Partitioning

```sql
-- Connect to primary (port 5000 via HAProxy)
docker exec -it pg-primary psql -U postgres -d postgres

-- ─── ACCOUNTS: Hash partitioned by account_id × 8 ─────────────
CREATE TABLE lab.accounts (
    account_id  UUID         NOT NULL DEFAULT gen_random_uuid(),
    owner_id    UUID         NOT NULL,
    currency    CHAR(3)      NOT NULL DEFAULT 'INR',
    balance     NUMERIC(20,6) NOT NULL DEFAULT 0 CHECK (balance >= 0),
    version     BIGINT       NOT NULL DEFAULT 0,
    status      VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id)
) PARTITION BY HASH (account_id);

-- Create 8 hash partitions
DO $$
BEGIN
    FOR i IN 0..7 LOOP
        EXECUTE format(
            'CREATE TABLE lab.accounts_%s PARTITION OF lab.accounts
             FOR VALUES WITH (MODULUS 8, REMAINDER %s)
             WITH (fillfactor = 70)',
            i, i
        );
    END LOOP;
END $$;

-- Index on each partition (automatically propagated to all)
CREATE INDEX idx_accounts_owner ON lab.accounts(owner_id);
CREATE INDEX idx_accounts_status ON lab.accounts(status)
    WHERE status IN ('ACTIVE', 'FROZEN');

-- ─── LEDGER ENTRIES: Range partitioned by created_at monthly ───
CREATE TABLE lab.ledger_entries (
    entry_id        UUID        NOT NULL DEFAULT gen_random_uuid(),
    account_id      UUID        NOT NULL,
    transaction_id  UUID        NOT NULL,
    entry_type      VARCHAR(10) NOT NULL CHECK (entry_type IN ('DEBIT','CREDIT')),
    amount          NUMERIC(20,6) NOT NULL CHECK (amount > 0),
    balance_after   NUMERIC(20,6) NOT NULL,
    idempotency_key UUID        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (entry_id, created_at)
) PARTITION BY RANGE (created_at);

-- Create partitions for study period (May–Dec 2025)
DO $$
DECLARE
    start_date DATE := '2025-05-01';
    end_date   DATE;
    month_num  INT;
    year_num   INT;
BEGIN
    FOR i IN 0..7 LOOP
        end_date   := start_date + INTERVAL '1 month';
        month_num  := EXTRACT(MONTH FROM start_date);
        year_num   := EXTRACT(YEAR  FROM start_date);
        EXECUTE format(
            'CREATE TABLE lab.ledger_entries_%s_%s
             PARTITION OF lab.ledger_entries
             FOR VALUES FROM (%L) TO (%L)
             WITH (fillfactor = 100)',  -- append-only!
            year_num, lpad(month_num::text, 2, '0'),
            start_date, end_date
        );
        -- BRIN on time column (naturally ordered inserts)
        EXECUTE format(
            'CREATE INDEX idx_ledger_%s_%s_brin
             ON lab.ledger_entries_%s_%s USING BRIN (created_at)
             WITH (pages_per_range = 32)',
            year_num, lpad(month_num::text, 2, '0'),
            year_num, lpad(month_num::text, 2, '0')
        );
        start_date := end_date;
    END LOOP;
END $$;

-- B-Tree on account_id for lookup across ledger
CREATE INDEX idx_ledger_account ON lab.ledger_entries(account_id, created_at);

-- Idempotency: unique across all partitions
CREATE UNIQUE INDEX idx_ledger_idempotency
    ON lab.ledger_entries(idempotency_key);

-- Verify partitions created
SELECT
    parent.relname AS parent_table,
    child.relname  AS partition,
    pg_size_pretty(pg_relation_size(child.oid)) AS size
FROM pg_inherits
JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
JOIN pg_class child  ON pg_inherits.inhrelid  = child.oid
WHERE parent.relname IN ('accounts', 'ledger_entries')
ORDER BY parent.relname, child.relname;
```

### 4.2 Autovacuum Tuning for Hot Tables

```sql
-- Apply aggressive autovacuum to high-traffic tables
ALTER TABLE lab.accounts
    SET (
        autovacuum_vacuum_scale_factor   = 0.01,   -- vacuum at 1% dead
        autovacuum_analyze_scale_factor  = 0.005,  -- analyze at 0.5%
        autovacuum_vacuum_cost_delay     = 2,       -- less throttling
        autovacuum_vacuum_threshold      = 1000
    );

-- ledger_entries is append-only → dead tuples only from failed retries
-- Can keep defaults; BRIN pages_per_range already set
ALTER TABLE lab.ledger_entries
    SET (
        autovacuum_vacuum_scale_factor  = 0.05,
        autovacuum_analyze_scale_factor = 0.01
    );
```

---

## 5. Practice Labs

### Lab 4.1 — Partition Pruning Verification (Day 1 — Jun 7)

```sql
-- ① Load test data
INSERT INTO lab.ledger_entries
    (account_id, transaction_id, entry_type, amount, balance_after, idempotency_key, created_at)
SELECT
    gen_random_uuid(),
    gen_random_uuid(),
    (ARRAY['DEBIT','CREDIT'])[floor(random()*2+1)],
    (random() * 10000)::NUMERIC(20,6),
    (random() * 100000)::NUMERIC(20,6),
    gen_random_uuid(),
    '2025-05-01'::TIMESTAMPTZ + (random() * INTERVAL '180 days')
FROM generate_series(1, 500000);

INSERT INTO lab.accounts (owner_id)
SELECT gen_random_uuid()
FROM generate_series(1, 100000);

-- ② Verify partition pruning
-- WITHOUT partition key → full scan of all partitions (bad)
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.ledger_entries
WHERE amount > 5000;
-- Observe: "Seq Scan on ledger_entries_XXXX" × 8 partitions

-- WITH partition key → only relevant partition scanned (good)
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.ledger_entries
WHERE amount > 5000
  AND created_at >= '2025-06-01'
  AND created_at <  '2025-07-01';
-- Observe: only "ledger_entries_2025_06" in plan

-- ③ Verify hash partitioning distributes evenly
SELECT
    tableoid::regclass AS partition,
    count(*)           AS row_count,
    pg_size_pretty(pg_relation_size(tableoid)) AS size
FROM lab.accounts
GROUP BY tableoid
ORDER BY partition;
-- All 8 partitions should have ~12,500 rows each (±5% is normal)

-- ④ Drop old partition (instant — no DELETE scan)
-- Simulate removing May data (2 months old)
\timing on
ALTER TABLE lab.ledger_entries
    DETACH PARTITION lab.ledger_entries_2025_05;
-- Timing: < 100ms — proves value over DELETE

-- Archive or drop:
DROP TABLE lab.ledger_entries_2025_05;
\timing off

-- ⑤ Add future partition dynamically
CREATE TABLE lab.ledger_entries_2026_01
    PARTITION OF lab.ledger_entries
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')
    WITH (fillfactor = 100);

CREATE INDEX idx_ledger_2026_01_brin
    ON lab.ledger_entries_2026_01 USING BRIN (created_at)
    WITH (pages_per_range = 32);
```

### Lab 4.2 — VACUUM Tuning & Bloat Measurement (Day 2 — Jun 9)

```sql
-- ① Generate bloat intentionally
ALTER TABLE lab.accounts SET (autovacuum_enabled = false);

-- Run 200K updates on balance
UPDATE lab.accounts
SET balance = balance + 1, version = version + 1
WHERE account_id IN (
    SELECT account_id FROM lab.accounts LIMIT 200000
);

-- Measure bloat with pgstattuple
SELECT
    table_len                              AS total_bytes,
    tuple_count                            AS live_tuples,
    dead_tuple_count                       AS dead_tuples,
    dead_tuple_percent,
    free_space,
    free_percent
FROM pgstattuple('lab.accounts_0');
-- Expect: dead_tuple_percent ≈ 66% (2 dead for every 1 live)

-- ② Run VACUUM VERBOSE and observe reclamation
VACUUM VERBOSE lab.accounts;
-- Watch output lines:
-- "found X removable, Y nonremovable row versions"
-- "removed X row versions in Y pages"
-- "index scans performed"

-- Measure after VACUUM
SELECT dead_tuple_percent FROM pgstattuple('lab.accounts_0');
-- Should drop to ~0%

-- Re-enable autovacuum
ALTER TABLE lab.accounts SET (autovacuum_enabled = true);

-- ③ Monitor autovacuum activity live
SELECT
    relname,
    n_dead_tup,
    n_live_tup,
    last_vacuum,
    last_autovacuum,
    last_analyze,
    last_autoanalyze
FROM pg_stat_user_tables
WHERE relname LIKE 'accounts%'
ORDER BY n_dead_tup DESC;

-- ④ XID age monitoring (critical)
SELECT
    relname,
    age(relfrozenxid)                        AS xid_age,
    2000000000 - age(relfrozenxid)           AS xid_remaining,
    CASE
        WHEN age(relfrozenxid) > 1000000000 THEN 'ALERT'
        WHEN age(relfrozenxid) > 500000000  THEN 'WARN'
        ELSE 'OK'
    END AS status
FROM pg_class
WHERE relkind = 'r'
  AND relfrozenxid != 0
ORDER BY xid_age DESC
LIMIT 20;
```

### Lab 4.3 — Secondary Index Handling on Partitions (Day 3 — Jun 11)

```sql
-- ① Indexes on partitioned tables — must create on parent
-- They automatically apply to all existing + future partitions

-- Create composite index used for ledger lookup
CREATE INDEX idx_ledger_acct_type_date
ON lab.ledger_entries(account_id, entry_type, created_at DESC);

-- Verify index exists on all partitions
SELECT
    tablename,
    indexname,
    pg_size_pretty(pg_relation_size(indexname::text)) AS index_size
FROM pg_indexes
WHERE tablename LIKE 'ledger_entries%'
  AND indexname LIKE 'idx_ledger_acct%'
ORDER BY tablename;

-- ② Global UNIQUE constraint on partitioned tables
-- Unique constraints in PG partitioning MUST include partition key
-- This means idempotency_key uniqueness requires including created_at
-- For true global uniqueness, use a separate lookup table:

CREATE TABLE lab.idempotency_keys (
    idempotency_key UUID    PRIMARY KEY,
    entry_id        UUID    NOT NULL,
    account_id      UUID    NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Consumer checks this table BEFORE inserting to ledger_entries
-- Guarantees exactly-once even across partitions

-- ③ Cross-partition JOIN performance
EXPLAIN (ANALYZE, BUFFERS)
SELECT
    a.account_id,
    a.balance,
    COUNT(le.entry_id) AS entry_count,
    SUM(CASE WHEN le.entry_type='DEBIT' THEN le.amount ELSE 0 END) AS total_debits
FROM lab.accounts a
JOIN lab.ledger_entries le ON a.account_id = le.account_id
WHERE le.created_at >= '2025-06-01'
  AND le.created_at <  '2025-07-01'
GROUP BY a.account_id, a.balance
ORDER BY total_debits DESC
LIMIT 100;
-- Partition pruning should limit ledger scan to June partition only
```

---

## 6. Phase 1 Benchmark Sprint

### 6.1 Target: 20K TPS Write + 80K QPS Read

```bash
# ────────────────────────────────────────────────────────────────
# WRITE BENCHMARK: 20K TPS target
# ────────────────────────────────────────────────────────────────

# Initialize pgbench schema at scale 200 (2B rows) on partitioned tables
docker exec -it pg-primary pgbench -U postgres -d postgres \
  -h 172.20.0.30 -p 5000 \
  -i -s 200 --foreign-keys --quiet

# Custom transaction script for partitioned accounts
cat > /tmp/ledger_bench.sql << 'EOF'
\set account_id random(1, 100000)
\set amount random(100, 10000)
\set idempotency_key random(1, 999999999)

BEGIN;
UPDATE lab.accounts
SET balance = balance - :amount,
    version = version + 1
WHERE account_id = (
    SELECT account_id FROM lab.accounts LIMIT 1 OFFSET :account_id
)
AND balance >= :amount
AND status = 'ACTIVE'
AND version = version;  -- optimistic lock check

INSERT INTO lab.ledger_entries
    (account_id, transaction_id, entry_type, amount, balance_after, idempotency_key)
VALUES (
    (SELECT account_id FROM lab.accounts LIMIT 1 OFFSET :account_id),
    gen_random_uuid(),
    'DEBIT',
    :amount,
    (SELECT balance FROM lab.accounts LIMIT 1 OFFSET :account_id),
    :idempotency_key::text::uuid
)
ON CONFLICT (idempotency_key) DO NOTHING;
COMMIT;
EOF

# Run 20K TPS benchmark
docker exec -it pg-primary pgbench -U postgres -d postgres \
  -h 172.20.0.30 -p 5000 \
  -c 200 -j 8 -T 300 \
  -f /tmp/ledger_bench.sql \
  -r \
  2>&1 | tee /tmp/phase1_write_benchmark.txt

# ────────────────────────────────────────────────────────────────
# READ BENCHMARK: 80K QPS target via k6
# ────────────────────────────────────────────────────────────────
```

```javascript
// C:\ddia-study\week4\scripts\read_80k.js
import http from 'k6/http';
import { check, sleep } from 'k6';

export let options = {
  stages: [
    { duration: '1m',  target: 1000  },  // warm up
    { duration: '3m',  target: 5000  },  // 80K QPS ÷ ~16 req/conn ≈ 5K concurrent
    { duration: '1m',  target: 0     },  // cool down
  ],
  thresholds: {
    http_req_duration: ['p(50)<10', 'p(99)<50'],
    http_req_failed:   ['<0.001'],
  },
};

export default function () {
  const accountId = Math.floor(Math.random() * 100000) + 1;

  // Route reads to replica (port 5001 via HAProxy)
  const res = http.get(
    `http://localhost:8080/api/accounts/${accountId}/balance`,
    { tags: { endpoint: 'balance_read' } }
  );

  check(res, {
    'status 200':       (r) => r.status === 200,
    'latency < 50ms':   (r) => r.timings.duration < 50,
  });
}
```

```bash
# Run k6
k6 run C:\ddia-study\week4\scripts\read_80k.js \
  --out json=C:\ddia-study\week4\results\k6_80k_qps.json

# ────────────────────────────────────────────────────────────────
# RESULTS TEMPLATE
# ────────────────────────────────────────────────────────────────
```

**Results file: `C:\ddia-study\week4\results\phase1_final_benchmark.txt`:**

```
═══════════════════════════════════════════════════════════════
  Phase 1 Final Benchmark — Jun 13, 2025
═══════════════════════════════════════════════════════════════
Machine:        MSI Alpha 17 CV · 64 GB RAM
Stack:          Patroni HA (1P + 2R) + HAProxy + Docker WSL2

WRITE BENCHMARK (pgbench):
  Clients: 200 | Threads: 8 | Duration: 300s
  TPS (including connections):  ___
  TPS (excluding connections):  ___
  Latency p50: ___ ms  p99: ___ ms
  Target 20K TPS: ACHIEVED / NOT ACHIEVED

READ BENCHMARK (k6 → Spring Boot → PG replica):
  VUs peak: 5000 | Duration: 5 min
  RPS achieved:  ___
  p50 latency:   ___ ms (target < 10ms)
  p99 latency:   ___ ms (target < 50ms)
  Error rate:    ___% (target < 0.1%)
  Target 80K QPS: ACHIEVED / NOT ACHIEVED

POSTGRESQL INTERNALS DURING BENCHMARK:
  Buffer hit ratio:           ___%  (target > 99%)
  WAL rate:                   ___ MB/s
  Checkpoint frequency:       ___ per hour
  Replication lag (steady):   ___ ms (target < 500ms)
  Max replication lag (peak): ___ ms (target < 3s)
  Autovacuum runs:            ___ (should not spike p99)
  Longest lock wait:          ___ ms
═══════════════════════════════════════════════════════════════
```

### 6.2 Grafana SLO Dashboard Setup

Import dashboard ID `9628` (PostgreSQL Exporter) from Grafana Labs and add these custom panels:

```
Panel 1: TPS over time
  Query: rate(pg_stat_bgwriter_checkpoints_timed[1m]) + rate(pg_stat_bgwriter_checkpoints_req[1m])

Panel 2: Buffer hit ratio
  Query: rate(pg_stat_bgwriter_buffers_clean[1m]) / (rate(pg_stat_bgwriter_buffers_clean[1m]) + rate(pg_stat_bgwriter_buffers_backend[1m]))

Panel 3: Replication lag (bytes)
  Query: pg_replication_slots_pg_wal_lsn_diff

Panel 4: Dead tuple accumulation rate
  Query: rate(pg_stat_user_tables_n_dead_tup[5m])

Panel 5: Autovacuum worker count
  Query: pg_stat_activity_count{wait_event_type="autovacuum"}
```

---

## 7. Spring Boot Integration

### 7.1 Partition-Aware Repository

```java
// LedgerEntryRepository with partition key in all queries
@Repository
public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, UUID> {

    // MUST include created_at for partition pruning
    @Query("""
        SELECT le FROM LedgerEntry le
        WHERE le.accountId = :accountId
          AND le.createdAt >= :from
          AND le.createdAt <  :to
        ORDER BY le.createdAt DESC
        """)
    List<LedgerEntry> findByAccountAndDateRange(
        @Param("accountId") UUID accountId,
        @Param("from")      Instant from,
        @Param("to")        Instant to,
        Pageable pageable
    );
}

// Bloat monitoring scheduled task
@Service
@Slf4j
public class VacuumMonitor {

    @Scheduled(fixedRate = 60_000)
    public void checkBloat() {
        String sql = """
            SELECT
                relname,
                n_dead_tup,
                n_live_tup,
                round(n_dead_tup * 100.0 /
                    nullif(n_live_tup + n_dead_tup, 0), 2) AS dead_pct
            FROM pg_stat_user_tables
            WHERE schemaname = 'lab'
              AND n_live_tup > 0
            ORDER BY dead_pct DESC NULLS LAST
            LIMIT 10
            """;

        // If dead_pct > 10% for a hot table → alert + trigger manual VACUUM
    }
}
```

---

## 8. Key Tradeoffs

**Hash vs Range partitioning for accounts.** Hash spreads write load evenly across 8 partitions — ideal for OLTP accounts table. Range partitioning on `account_id` is wrong (UUIDs are random, no natural range). Range on `created_at` is correct for `ledger_entries` where you want to drop old months cheaply.

**Number of partitions vs management overhead.** 8 partitions for accounts is enough at 1M accounts — each partition ~125K rows, each VACUUM fast. 100 partitions would over-engineer (planner overhead, more index metadata). For time-series, monthly partitions are the sweet spot — not too many (12/year), easy to reason about TTL.

**autovacuum_vacuum_scale_factor on hot tables.** Default 0.2 means 20% bloat before cleanup on a 1M-row accounts table = 200K dead tuples. At 20K TPS (each transaction touches accounts), you accumulate 200K dead tuples in ~10 seconds. Set `0.01` on hot tables. Trade-off: more frequent vacuums use more I/O — set `autovacuum_vacuum_cost_delay=2ms` to reduce throttling on NVMe.

**Partition pruning requires partition key in WHERE clause.** This is a hard constraint you must enforce at the application layer. A query joining ledger_entries without `created_at` filter reads all 8 monthly partitions. Add a linting rule in code review: all ledger queries must include date range. Use JPA named queries with required date parameters (not optional).

**XID wraparound is an existential risk.** At 20K TPS (20K XIDs/second), you consume 1.7 billion XIDs per day. PostgreSQL's freeze threshold is 200M by default — autovacuum will freeze tables constantly. Monitor `age(relfrozenxid)` in Grafana with alert at 1B. This is not theoretical — Facebook, GitHub, and Cloudflare have all experienced XID wraparound incidents.

---

## 9. Week 4 Self-Assessment

1. You have `ledger_entries` with monthly range partitions. A query runs `SELECT SUM(amount) FROM ledger_entries WHERE account_id = X` without a date filter. What happens physically? How do you fix it at both the DB and application layer?

2. Your `accounts` table with 1M rows has `autovacuum_vacuum_scale_factor = 0.2`. At 20K TPS with 1 UPDATE per transaction, how long (in seconds) before autovacuum triggers? Calculate it.

3. After running `VACUUM VERBOSE accounts_3`, the partition size has not shrunk despite removing 500K dead tuples. Why? What command actually shrinks the file, and what is its impact on availability?

4. Explain XID wraparound in plain language. What is the maximum write throughput in TPS before you need to be concerned about the 150M transaction age threshold (with default vacuum_freeze_table_age)?

5. You need a globally unique `idempotency_key` across all `ledger_entries` partitions. PostgreSQL's UNIQUE constraint on a partitioned table must include the partition key (`created_at`). Walk through the design of a solution that guarantees global uniqueness without this constraint.

6. The Phase 1 benchmark hits 15K TPS but stalls at 18K. Your Grafana shows checkpoint frequency at 8/hour (target ≤ 4/hour) and shared_buffers hit ratio at 96%. What are the two most likely bottlenecks and how do you address each?

---

## 10. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.6 pp.199–216 | Full partitioning chapter — hash, range, secondary indexes |
| Ch.6 pp.201–205 | Key-range vs hash partitioning with hot-spot examples |
| Ch.3 pp.70–72 | Hash indexes — why they aren't B-trees |

### Deep-Dive Resources

- **"PostgreSQL Partitioning"** — postgresql.org/docs/16/ddl-partitioning.html — official reference, pruning rules
- **"The Internals of PostgreSQL Chapter 6"** — Hironobu Suzuki — VACUUM internals, FSM, visibility map
- **"Understanding autovacuum"** — Bruce Momjian — PostgreSQL conference talk on autovacuum internals
- **"Transaction ID Wraparound: A Love Story"** — Brandur Leach (brandur.org) — real production incident analysis
- **"PostgreSQL Partition Pruning"** — David Rowley (blog) — how the planner uses partition metadata
- **pgstattuple extension** — postgresql.org/docs/16/pgstattuple.html — measuring dead tuple bloat

### Phase 2 Preview

Next week begins **Phase 2: Distributed Systems Theory**. You leave single-node (even if HA) PostgreSQL and start thinking about what happens when systems are distributed across unreliable networks. DDIA Ch.8 covers partial failures, clock skew, and network unreliability. The lab uses **Toxiproxy** to inject real network faults into your Patroni cluster and observe circuit breaker behavior from your Spring Boot service.
