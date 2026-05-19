# Week 5 — Sharding, Partitioning & Multitenancy

> **Phase 2 | Dates: Jun 15–19 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.7 Sharding — Hash/Range, Global Secondary Indexes, Multitenancy**
> **Engines: PostgreSQL 16 Hash + Range partitioning (Mon–Thu) · SQL Server Table Partitioning (Friday)**
> **Target: Hot-spot-free hash sharding · Partition pruning proof · Multitenancy RLS pattern**

---

## C4 Architecture Diagrams

> 📄 **Colorful PDF:** `week5_c4_diagrams.pdf` — sharding topology, partition routing, GSI cost, multitenancy patterns.

---

### Diagram 1 — C4 Context: Week 5 Lab System

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Week 5 Docker Stack (same RAM as Week 4 — Patroni HA stays running)    │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  PostgreSQL 16 (Patroni: primary + 2 replicas)                  │   │
│  │  lab.accounts   → HASH × 8 partitions (by account_id)           │   │
│  │  lab.orders     → RANGE monthly (by created_at)                 │   │
│  │  lab.events     → HASH × 4 (by tenant_id) + RANGE sub-partition │   │
│  │  lab.tenants    → Row-Level Security (multitenancy demo)         │   │
│  └──────────────────────────────────────────────────────────────────┘   │
│                                                                          │
│  New Week 5 concepts:                                                    │
│  ├── HASH partitioning × 8: hot-spot elimination for accounts            │
│  ├── RANGE monthly: ledger_entries append-only (fillfactor=100, BRIN)   │
│  ├── Sub-partitioning: HASH × tenant first, then RANGE by date          │
│  ├── Global Secondary Index (GSI): cross-shard queries via routing table │
│  └── Multitenancy: schema-per-tenant vs row-level-security comparison    │
│                                                                          │
│  SQL Server Friday:                                                      │
│  ├── Table partitioning (RANGE LEFT / RANGE RIGHT)                      │
│  ├── Partition function + scheme                                         │
│  ├── Partition elimination verification (EXPLAIN → seek on N partitions) │
│  └── Row-Level Security (RLS) for multitenancy                          │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### Diagram 2 — Hash vs Range Partitioning Decision

```
  DDIA Ch.7 — Partitioning Strategies

  HASH PARTITIONING:
  ┌──────────────────────────────────────────────────────────────────────┐
  │  hash(account_id) % 8 → shard 0..7                                  │
  │                                                                      │
  │  Shard 0: account_id 7, 15, 23...  (evenly distributed)            │
  │  Shard 1: account_id 1, 9, 17...                                    │
  │  ...                                                                 │
  │  Shard 7: account_id 6, 14, 22...                                   │
  │                                                                      │
  │  Pros: eliminates hot spots (no "celebrity account" problem)        │
  │  Cons: range queries span ALL shards → expensive scatter/gather     │
  │  Use for: write-heavy OLTP (accounts, users, payments)              │
  └──────────────────────────────────────────────────────────────────────┘

  RANGE PARTITIONING:
  ┌──────────────────────────────────────────────────────────────────────┐
  │  created_at RANGE by month → partition per month                     │
  │                                                                      │
  │  orders_2025_05: May 1–31 rows                                      │
  │  orders_2025_06: Jun 1–30 rows                                      │
  │  orders_2026_05: current month rows  ← hot partition (all writes!)  │
  │                                                                      │
  │  Pros: time-range queries → partition pruning → read only N months  │
  │  Cons: hot partition (current month gets all writes) — accept this  │
  │  Use for: append-only event logs, ledger, orders (time-based)       │
  └──────────────────────────────────────────────────────────────────────┘

  CONSISTENT HASHING (DDIA Ch.7 p.264):
  ┌──────────────────────────────────────────────────────────────────────┐
  │  Keys mapped to a ring → each node owns a range of the ring         │
  │  Add/remove node → only adjacent keys migrate (not full reshuffle)  │
  │  Used by: Cassandra, DynamoDB, Riak                                 │
  │  PostgreSQL: static hash (reblanacing = create new hash table)      │
  │  Alternative: pglogical + table splitting for online rebalancing    │
  └──────────────────────────────────────────────────────────────────────┘

  YOUR CAPSTONE 1 DECISION:
  accounts:       HASH × 8   (write-heavy, avoid hot spot)
  ledger_entries: RANGE monthly (append-only, time queries)
  NEVER: range on account_id → shard 0 would be "000000–100000" hot!
```

---

### Diagram 3 — Global Secondary Index (GSI) — DDIA Ch.7 NEW

```
  DDIA Ch.7 p.271 — Partitioning Secondary Indexes

  Problem: accounts partitioned by HASH(account_id)
  Query:   SELECT * FROM accounts WHERE email = 'alice@example.com'
           → email is NOT the partition key → must scan ALL 8 shards!

  APPROACH 1: Document-partitioned (local) secondary index
  ┌───────────────────────────────────────────────────────────────────┐
  │  Each shard maintains its own index on email                     │
  │  Query: scatter to ALL 8 shards, gather results                  │
  │  Write: fast (index updated locally)                              │
  │  Read:  expensive (8 parallel queries, even for 1 matching row)  │
  │  Used by: Elasticsearch (each shard has its own inverted index)  │
  └───────────────────────────────────────────────────────────────────┘

  APPROACH 2: Term-partitioned (global) secondary index
  ┌───────────────────────────────────────────────────────────────────┐
  │  Separate routing table: email → account_id shard                 │
  │                                                                   │
  │  email_idx (separate table, single shard):                       │
  │  'alice@example.com' → account_id=42 (shard 2)                  │
  │  'bob@example.com'   → account_id=87 (shard 7)                  │
  │                                                                   │
  │  Query: lookup email_idx → get account_id → go to correct shard  │
  │  Write: TWO writes: update email_idx + update correct shard      │
  │  Read:  fast (2 hops: routing table + target shard)              │
  │  Risk:  routing table = new hot spot! replicate it               │
  │  Used by: DynamoDB GSI, Spanner, your custom email_idx table     │
  └───────────────────────────────────────────────────────────────────┘

  PostgreSQL implementation of GSI:
  CREATE TABLE email_routing_idx (
      email       TEXT PRIMARY KEY,
      account_id  BIGINT NOT NULL,
      shard_num   INT GENERATED ALWAYS AS (hashint8(account_id) % 8) STORED
  );
  -- On INSERT accounts: also INSERT into email_routing_idx (same txn via trigger)
  -- On query by email: lookup email_routing_idx → get account_id → query shard
```

---

### Diagram 4 — Multitenancy Patterns

```
  DDIA Ch.7 p.274 — Multitenancy Sharding Strategies

  PATTERN 1: Schema-per-tenant
  ┌──────────────────────────────────────────────────────────────────┐
  │  CREATE SCHEMA tenant_a; CREATE SCHEMA tenant_b;                 │
  │  Pros: complete data isolation, easy backup per tenant           │
  │  Cons: schema explosion (1000 tenants = 1000 schemas × N tables)│
  │         DDL migration = 1000 ALTER TABLE statements              │
  │  Use when: strict compliance requirements (SOC2, HIPAA isolation) │
  └──────────────────────────────────────────────────────────────────┘

  PATTERN 2: Row-Level Security (single schema)
  ┌──────────────────────────────────────────────────────────────────┐
  │  All tenants in one table, tenant_id column                      │
  │  ALTER TABLE orders ENABLE ROW LEVEL SECURITY;                   │
  │  CREATE POLICY tenant_isolation ON orders                        │
  │    USING (tenant_id = current_setting('app.tenant_id')::UUID);  │
  │                                                                  │
  │  SET app.tenant_id = 'tenant-a-uuid';                           │
  │  SELECT * FROM orders; → only tenant A rows visible ✅           │
  │                                                                  │
  │  Pros: single schema, easy DDL migration, flexible               │
  │  Cons: noisy neighbour (large tenant degrades small tenant)      │
  │  Use when: SaaS products, thousands of tenants                   │
  └──────────────────────────────────────────────────────────────────┘

  PATTERN 3: Hash partition by tenant_id (chosen for Capstone 3)
  ┌──────────────────────────────────────────────────────────────────┐
  │  Partition by HASH(tenant_id) → each shard owns N tenants        │
  │  Sub-partition by RANGE(created_at) → time pruning within shard  │
  │                                                                  │
  │  Pros: noisy neighbour isolated to N shards, not all tenants     │
  │  Cons: can't reshard without downtime (hash is fixed)            │
  │  Use when: known number of large tenants, compliance needed      │
  └──────────────────────────────────────────────────────────────────┘

  SQL Server equivalent:
  PATTERN 2 (RLS): CREATE SECURITY POLICY TenantFilter
                   ADD FILTER PREDICATE fn_tenant_isolation(tenant_id)
                   ON dbo.orders  ← identical concept to PostgreSQL RLS
```

---

## Table of Contents

1. [Weekly Schedule](#1-weekly-schedule)
2. [Monday — Sharding Theory + Hash Partitioning Lab (30m+30m)](#2-monday)
3. [Tuesday — Range Partitioning + Partition Pruning (30m+30m)](#3-tuesday)
4. [Wednesday — Global Secondary Indexes + Multitenancy (30m+30m)](#4-wednesday)
5. [Thursday — Full Lab: Rebalancing + Hot Partition Simulation (60m)](#5-thursday)
6. [Friday — SQL Server Partitioning + RLS (60m)](#6-friday)
7. [Key Tradeoffs](#7-key-tradeoffs)
8. [Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬──────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                     │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Monday  │  30m + 30m     │  DDIA Ch.7: hash vs range, consistent hashing│
│          │                │  Lab: CREATE TABLE ... PARTITION BY HASH(8)  │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Tuesday │  30m + 30m     │  Range partitioning · partition pruning proof │
│          │                │  Lab: EXPLAIN → Index Scan on N partitions    │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Wednesday│ 30m + 30m     │  GSI routing table · Multitenancy RLS        │
│           │               │  Lab: email_routing_idx + RLS policy demo    │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Thursday│  60m lab       │  Hot partition simulation · pgbench per shard │
│          │                │  Sub-partition: HASH × tenant + RANGE × date │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Friday  │  60m SQL Server│  Partition function + scheme · pruning test  │
│          │                │  RLS Security Policy · partition stats DMVs  │
└──────────┴────────────────┴──────────────────────────────────────────────┘
```

---

## 2. Monday — Theory + Hash Partitioning Lab

### Theory (30 min)

**DDIA Ch.7 — Why Shard?** A single PostgreSQL node on your MSI machine handles 20K TPS comfortably (Phase 1 proved this). Sharding becomes necessary when: (1) dataset exceeds single-machine RAM + NVMe capacity, (2) write throughput exceeds single-machine network/disk, or (3) geographic latency requires data co-location. DDIA's key insight: sharding without replication is pointless — combine both (Phase 2 builds on Phase 1's Patroni HA).

**Partition key selection (DDIA Ch.7 p.261):** The partition key determines load distribution. A bad key (e.g., `status` with values PENDING/COMPLETED) creates hot partitions. A good key has high cardinality and uniform access patterns. `account_id` is ideal for a financial ledger — billions of possible values, accessed uniformly.

### Lab (30 min)

```sql
-- ① Hash partitioned accounts table (× 8 shards)
CREATE TABLE lab.accounts_sharded (
    account_id  BIGINT       NOT NULL,
    tenant_id   UUID         NOT NULL,
    owner_name  VARCHAR(200) NOT NULL,
    balance     NUMERIC(20,6) NOT NULL DEFAULT 0,
    status      VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE',
    version     BIGINT       NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id)
) PARTITION BY HASH (account_id);

-- Create 8 hash partitions
DO $$
BEGIN
  FOR i IN 0..7 LOOP
    EXECUTE format(
      'CREATE TABLE lab.accounts_sharded_%s
       PARTITION OF lab.accounts_sharded
       FOR VALUES WITH (MODULUS 8, REMAINDER %s)
       WITH (fillfactor = 70)',
      i, i
    );
  END LOOP;
END $$;

-- ② Load 1M accounts — verify even distribution
INSERT INTO lab.accounts_sharded (account_id, tenant_id, owner_name, balance)
SELECT
    s,
    gen_random_uuid(),
    'User-' || s,
    (random() * 100000)::NUMERIC(20,6)
FROM generate_series(1, 1000000) s;

-- ③ Verify even distribution across 8 shards (DDIA hot-spot proof)
SELECT
    tableoid::regclass          AS shard,
    count(*)                    AS row_count,
    round(count(*) * 100.0 / (SELECT count(*) FROM lab.accounts_sharded), 1)
                                AS pct
FROM lab.accounts_sharded
GROUP BY tableoid
ORDER BY shard;
-- Expected: each shard ≈ 125,000 rows ≈ 12.5% — confirm no hot spot ✅

-- ④ Point query: goes to exactly 1 shard
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM lab.accounts_sharded WHERE account_id = 42;
-- Shows: Seq Scan on accounts_sharded_X (only 1 partition!)
-- Partitions: Scanned=1 / Total=8  ← partition pruning working ✅
```

---

## 3. Tuesday — Range Partitioning + Pruning

```sql
-- ① Range monthly partition for ledger (append-only pattern)
CREATE TABLE lab.ledger_entries (
    entry_id    BIGSERIAL,
    account_id  BIGINT        NOT NULL,
    amount      NUMERIC(20,6) NOT NULL,
    entry_type  VARCHAR(20)   NOT NULL,
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (entry_id, created_at)
) PARTITION BY RANGE (created_at);

-- Create monthly partitions (fillfactor=100 for append-only)
DO $$
DECLARE
    start_date DATE := '2025-01-01';
    end_date   DATE;
BEGIN
  FOR i IN 0..11 LOOP
    end_date := start_date + INTERVAL '1 month';
    EXECUTE format(
      'CREATE TABLE lab.ledger_%s
       PARTITION OF lab.ledger_entries
       FOR VALUES FROM (%L) TO (%L)
       WITH (fillfactor = 100)',
      to_char(start_date, 'YYYY_MM'),
      start_date, end_date
    );
    -- BRIN index on each partition (append-only = BRIN is perfect)
    EXECUTE format(
      'CREATE INDEX idx_ledger_%s_brin
       ON lab.ledger_%s USING BRIN (created_at)
       WITH (pages_per_range = 32)',
      to_char(start_date, 'YYYY_MM'),
      to_char(start_date, 'YYYY_MM')
    );
    start_date := end_date;
  END LOOP;
END $$;

-- ② Load 5M entries spread across months
INSERT INTO lab.ledger_entries (account_id, amount, entry_type, created_at)
SELECT
    (random() * 100000)::BIGINT + 1,
    (random() * 10000 - 5000)::NUMERIC(20,6),
    CASE WHEN random() < 0.5 THEN 'CREDIT' ELSE 'DEBIT' END,
    '2025-01-01'::TIMESTAMPTZ + (random() * 365 * 24 * 3600 || ' seconds')::INTERVAL
FROM generate_series(1, 5000000);

-- ③ PARTITION PRUNING PROOF (key DDIA concept)
-- Query with date range: only scans relevant months
EXPLAIN (ANALYZE)
SELECT count(*) FROM lab.ledger_entries
WHERE created_at BETWEEN '2025-06-01' AND '2025-06-30';
-- Look for: "Partitions: ledger_2025_06" ONLY → pruning works ✅
-- Lines: "Partitions selected: 1 out of 12"

-- Query without date range: scans ALL partitions (expensive!)
EXPLAIN (ANALYZE)
SELECT count(*) FROM lab.ledger_entries WHERE account_id = 42;
-- Look for: "Partitions selected: 12 out of 12" ← DANGER!
-- This is why you MUST include partition key in every query
-- Fix: always include created_at filter in WHERE clause

-- ④ Partition size distribution
SELECT
    c.relname                   AS partition,
    pg_size_pretty(pg_relation_size(c.oid)) AS size,
    s.n_live_tup                AS live_rows
FROM pg_class c
JOIN pg_stat_user_tables s ON c.relname = s.relname
WHERE c.relname LIKE 'ledger_2025_%'
ORDER BY c.relname;
```

---

## 4. Wednesday — GSI + Multitenancy RLS

```sql
-- ① Global Secondary Index routing table
CREATE TABLE lab.email_routing_idx (
    email       TEXT           PRIMARY KEY,
    account_id  BIGINT         NOT NULL,
    shard_num   INT GENERATED ALWAYS AS
                (abs(hashint8(account_id)) % 8) STORED
);

-- Trigger to maintain GSI on accounts INSERT
CREATE OR REPLACE FUNCTION lab.maintain_email_gsi()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO lab.email_routing_idx (email, account_id)
    VALUES (NEW.owner_name || '@example.com', NEW.account_id)
    ON CONFLICT (email) DO UPDATE SET account_id = EXCLUDED.account_id;
    RETURN NEW;
END $$;

CREATE TRIGGER trg_accounts_gsi
AFTER INSERT OR UPDATE ON lab.accounts_sharded
FOR EACH ROW EXECUTE FUNCTION lab.maintain_email_gsi();

-- GSI query: 2 hops vs 8-way scatter
EXPLAIN (ANALYZE)
SELECT a.* FROM lab.email_routing_idx e
JOIN lab.accounts_sharded a ON e.account_id = a.account_id
WHERE e.email = 'User-42@example.com';
-- Only scans 1 shard (not all 8) ✅

-- ② Row-Level Security multitenancy
CREATE TABLE lab.tenant_orders (
    order_id    BIGSERIAL PRIMARY KEY,
    tenant_id   UUID     NOT NULL,
    amount      NUMERIC  NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE lab.tenant_orders ENABLE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON lab.tenant_orders
    USING (tenant_id = current_setting('app.tenant_id', true)::UUID);

-- Test: tenant A only sees its own rows
INSERT INTO lab.tenant_orders (tenant_id, amount) VALUES
    ('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 100),
    ('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 200);

SET app.tenant_id = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
SELECT * FROM lab.tenant_orders;  -- Only sees amount=100 ✅

SET app.tenant_id = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb';
SELECT * FROM lab.tenant_orders;  -- Only sees amount=200 ✅

-- Performance impact: EXPLAIN shows RLS predicate added automatically
EXPLAIN SELECT * FROM lab.tenant_orders;
-- Filter: (tenant_id = (current_setting('app.tenant_id', true))::uuid)
```

---

## 5. Thursday — Full Lab

```bash
# Hot partition simulation and rebalancing
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 100 -j 4 -T 120 -r \
  --file /tmp/shard_bench.sql

# Measure per-partition write distribution
docker exec -it pg-primary psql -U ddia -d labdb -c "
SELECT tableoid::regclass AS shard,
       n_tup_ins, n_tup_upd, n_tup_del
FROM pg_stat_user_tables
WHERE relname LIKE 'accounts_sharded_%'
ORDER BY relname;"
# All shards should show similar n_tup_ins ← no hot spot ✅

# Sub-partition: HASH by tenant + RANGE by month
CREATE TABLE lab.tenant_events (
    tenant_id  UUID        NOT NULL,
    event_id   BIGSERIAL,
    event_type VARCHAR(50) NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY HASH (tenant_id);

-- 4 hash partitions, each sub-partitioned by month
CREATE TABLE lab.tenant_events_0 PARTITION OF lab.tenant_events
    FOR VALUES WITH (MODULUS 4, REMAINDER 0)
    PARTITION BY RANGE (occurred_at);
```

---

## 6. Friday — SQL Server Partitioning + RLS

```sql
USE ddia_lab;
GO

-- ① Partition function (RANGE RIGHT = boundary belongs to right partition)
CREATE PARTITION FUNCTION pf_monthly (DATETIME2)
AS RANGE RIGHT FOR VALUES (
    '2025-02-01','2025-03-01','2025-04-01','2025-05-01',
    '2025-06-01','2025-07-01','2025-08-01','2025-09-01',
    '2025-10-01','2025-11-01','2025-12-01','2026-01-01'
);
GO

-- ② Partition scheme
CREATE PARTITION SCHEME ps_monthly
AS PARTITION pf_monthly ALL TO ([PRIMARY]);
GO

-- ③ Partitioned table
CREATE TABLE dbo.ledger_entries (
    entry_id    BIGINT IDENTITY(1,1),
    account_id  BIGINT NOT NULL,
    amount      DECIMAL(20,6) NOT NULL,
    entry_type  VARCHAR(20) NOT NULL,
    created_at  DATETIME2 NOT NULL DEFAULT SYSDATETIME(),
    PRIMARY KEY (entry_id, created_at)
) ON ps_monthly(created_at);
GO

-- ④ Verify partition pruning (= PostgreSQL partition elimination)
SELECT DISTINCT partition_number, row_count
FROM sys.dm_db_partition_stats
WHERE object_id = OBJECT_ID('dbo.ledger_entries')
ORDER BY partition_number;

-- Query with date filter → partition elimination
SET STATISTICS IO ON;
SELECT count(*) FROM dbo.ledger_entries
WHERE created_at >= '2025-06-01' AND created_at < '2025-07-01';
-- Check: Actual Partition count = 1 (not all 12) ✅

-- ⑤ Row-Level Security (= PostgreSQL RLS — identical concept!)
CREATE TABLE dbo.tenant_orders (
    order_id   BIGINT IDENTITY(1,1) PRIMARY KEY,
    tenant_id  UNIQUEIDENTIFIER NOT NULL,
    amount     DECIMAL(12,2) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSDATETIME()
);

-- Security predicate function
CREATE FUNCTION dbo.fn_tenant_security(@tenant_id UNIQUEIDENTIFIER)
RETURNS TABLE WITH SCHEMABINDING AS
RETURN SELECT 1 AS result
WHERE @tenant_id = CAST(SESSION_CONTEXT(N'tenant_id') AS UNIQUEIDENTIFIER);
GO

-- Create security policy
CREATE SECURITY POLICY TenantFilter
    ADD FILTER PREDICATE dbo.fn_tenant_security(tenant_id)
    ON dbo.tenant_orders
WITH (STATE = ON);
GO

-- Test: set session context and verify isolation
EXEC sp_set_session_context @key=N'tenant_id',
     @value='AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA';
SELECT * FROM dbo.tenant_orders; -- Only tenant A rows ✅
```

---

## 7. Key Tradeoffs

**Hash partitioning eliminates hot spots but kills range queries.** A HASH × 8 on `account_id` distributes writes perfectly — no single shard gets 90% of traffic. But `SELECT * FROM accounts WHERE balance > 10000` must scatter to all 8 shards and gather. For an OLTP financial ledger where queries are always by `account_id`, this is the correct trade-off. DDIA Ch.7: "If you are querying by partition key, you go directly to the right node. But secondary index queries are scatter/gather."

**Range partitioning creates a hot current-month partition — and that's acceptable.** Every new ledger entry goes to `ledger_2026_05`. This partition is hot by design. The mitigation: (1) the current partition is always in shared_buffers (hot = cached), (2) fillfactor=100 maximises sequential write throughput, (3) reads query historical months — partition pruning prevents touching the hot partition.

**GSI trades write latency for read efficiency.** A global secondary index on `email` requires two writes per account INSERT (the account + the routing entry) and must be maintained in the same transaction to be consistent. The benefit: email lookups avoid 8-way scatter/gather. If email lookups are rare, the local scatter/gather approach is simpler. Only add GSI when the non-partition-key lookup is genuinely hot.

**RLS multitenancy adds latency proportional to predicate complexity.** PostgreSQL and SQL Server both support RLS with nearly identical syntax and semantics. The performance cost is a predicate added to every query — typically < 0.1ms overhead. The operational cost is that superuser connections bypass RLS (PostgreSQL `BYPASSRLS` role) — always use a restricted application role, never superuser for tenant queries.

---

## 8. Self-Assessment

1. Your `orders` table is partitioned by HASH(customer_id) × 8. A query runs `SELECT * FROM orders WHERE created_at > '2026-01-01'`. How many partitions are scanned? Why? What would you change?

2. Explain consistent hashing (DDIA Ch.7 p.264). How does it differ from static hash partitioning? What problem does it solve during cluster rebalancing?

3. You have accounts partitioned by HASH(account_id) × 8. A support engineer needs `SELECT * FROM accounts WHERE email = 'alice@company.com'`. Describe two approaches (local index scatter/gather vs GSI routing table). Which is better if this query runs 1,000 times/second?

4. Draw the sub-partitioning strategy for `tenant_events`: HASH(tenant_id) × 4, each sub-partitioned RANGE by month. How does a query `WHERE tenant_id = X AND created_at BETWEEN A AND B` benefit from both partition levels?

5. SQL Server RANGE RIGHT vs RANGE LEFT: what is the difference? If your boundary value is `'2026-06-01'`, which partition does that date belong to in RANGE RIGHT vs RANGE LEFT?

---

## 9. Further Reading

| Pages | Topic |
|---|---|
| Ch.7 pp.255–276 | Sharding — full chapter (DDIA 2nd ed) |
| Ch.7 pp.261–266 | Partition key selection, consistent hashing |
| Ch.7 pp.268–274 | Secondary indexes across partitions (GSI) |
| Ch.7 pp.274–276 | Multitenancy sharding NEW section |

- [PostgreSQL Table Partitioning](https://www.postgresql.org/docs/16/ddl-partitioning.html) — hash, range, list partitioning
- [SQL Server Partition Functions](https://learn.microsoft.com/en-us/sql/relational-databases/partitions/create-partitioned-tables-and-indexes) — RANGE LEFT vs RIGHT
- [PostgreSQL Row Security](https://www.postgresql.org/docs/16/ddl-rowsecurity.html) — RLS policy creation
- [SQL Server Row-Level Security](https://learn.microsoft.com/en-us/sql/relational-databases/security/row-level-security) — Security Policy, filter predicates
