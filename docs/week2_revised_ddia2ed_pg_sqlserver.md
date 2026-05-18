# Week 2 — Data Models, MVCC & Index Types

> **Phase 1 | Dates: May 26–30 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.3 (Data Models + GraphQL + Event Sourcing/CQRS) + Ch.4 (MVCC, Indexes)**
> **Engines: PostgreSQL 16 (Mon–Thu labs) · SQL Server 2022 Developer (Friday dedicated lab)**
> **Target: 10K writes/sec · All index types benchmarked · MVCC dead tuple lifecycle observed**

---

## C4 Architecture Diagrams

> 📄 **Full colorful PDF:** `week2_c4_diagrams.pdf` — 8 pages, all diagrams with color-coded components.
> Open alongside this file during each lab session.

---

### Diagram 1 — C4 Context: Week 2 Lab System *(Monday Setup)*

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  MSI Alpha 17 CV · 64 GB RAM · Windows 11 + WSL2 + Docker Desktop          │
│                                                                             │
│  [You: Software Architect]  ──develops──▶  [Spring Boot 3.5 :8080]         │
│       │ GUI queries                                 │ JDBC :5432            │
│       │                                             ▼                       │
│  ┌────┼────────── Docker Compose Stack (WSL2 · 48 GB) ──────────────────┐  │
│  │    │                                                                  │  │
│  │    │  ┌───────────────────────────────────────────────────────────┐  │  │
│  │    │  │  PostgreSQL 16  (:5432 · 6 GB)                           │  │  │
│  │    │  │  Extensions: pageinspect · pgstattuple · pg_buffercache  │  │  │
│  │    │  │              pg_stat_statements                           │  │  │
│  │    │  │  Tables: lab.orders · lab.accounts · lab.events (JSONB)  │  │  │
│  │    │  │  Index types: B-Tree · GIN · BRIN · Hash · Partial       │  │  │
│  │    │  │  MVCC: xmin/xmax/ctid visible via pageinspect            │  │  │
│  │    │  └───────────────────────────────────────────────────────────┘  │  │
│  │    │  ┌─────────────┐  ┌──────────┐  ┌────────────┐                 │  │
│  │    │  │ pg_exporter │  │Prometheus│  │  Grafana   │                 │  │
│  │    │  │   :9187     │  │  :9090   │  │   :3000    │                 │  │
│  │    │  └─────────────┘  └──────────┘  └────────────┘                 │  │
│  │    │  ┌───────────────────────────────────────────┐                  │  │
│  │    │  │  SQL Server 2022 Developer  (:1433 · 4 GB)│ ← Friday only   │  │
│  │    │  │  Row versioning (RCSI) · Ghost cleanup     │                 │  │
│  │    │  │  Columnstore indexes · JSON support        │                 │  │
│  │    │  └───────────────────────────────────────────┘                  │  │
│  └────┼──────────────────────────────────────────────────────────────────┘  │
│       └──────────────▶ [Azure Data Studio] → connects :5432 & :1433         │
└─────────────────────────────────────────────────────────────────────────────┘

New in Week 2 vs Week 1:
  PostgreSQL: extensions pgstattuple (dead tuple bloat) + pg_stat_statements
  SQL Server:  RCSI enabled, columnstore indexes, JSON_VALUE queries
  Spring Boot: event-sourcing repository pattern (immutable event log)
```

---

### Diagram 2 — MVCC Row Version Lifecycle *(Tuesday Theory + Lab)*

```
  MVCC: Multi-Version Concurrency Control
  Every UPDATE creates a NEW row version — old version stays until VACUUM

  ① INSERT (xmin=100, xmax=0):
  ┌──────────────────────────────────────────────────────────────────┐
  │  ctid=(0,1) │ xmin=100 │ xmax=0   │ data: {id:1, status:PENDING}│
  │             │ txn created│ still alive│                          │
  └──────────────────────────────────────────────────────────────────┘

  ② UPDATE by txn 205 → NEW version, old marked dead (xmax=205):
  ┌──────────────────────────────────────────────────────────────────┐
  │  ctid=(0,1) │ xmin=100 │ xmax=205  │ DEAD — invisible to new txn│
  ├──────────────────────────────────────────────────────────────────┤
  │  ctid=(0,2) │ xmin=205 │ xmax=0    │ LIVE — {id:1, COMPLETED}   │
  └──────────────────────────────────────────────────────────────────┘

  ③ Dead tuple accumulation → table BLOAT:
  ┌─────────┬─────────┬─────────┬─────────┬─────────┬─────────┐
  │LIVE(0,2)│DEAD(0,1)│LIVE(1,1)│DEAD(1,2)│DEAD(1,3)│LIVE(2,1)│
  │         │ wasted! │         │ wasted! │ wasted! │         │
  └─────────┴─────────┴─────────┴─────────┴─────────┴─────────┘
  n_dead_tup in pg_stat_user_tables — monitor this!

  ④ VACUUM reclaims dead tuples (no file shrink!):
  ┌─────────┬──────────┬─────────┬──────────┬──────────┐
  │LIVE(0,2)│FREE SPACE│LIVE(1,1)│FREE SPACE│LIVE(2,1) │
  │         │(FSM)     │         │(FSM)     │          │
  └─────────┴──────────┴─────────┴──────────┴──────────┘
  VACUUM FULL: rewrites table — shrinks file — AccessExclusiveLock!

  HOT Update (no index update):
  Condition: same page has free space AND updated column NOT indexed
  Effect: new ctid (0,2) → ctid chain within same page
  Result: index NOT updated — saves WAL + I/O
  Observe: n_tup_hot_upd / n_tup_upd > 80% = good fillfactor

  SQL Server equivalent:
  RCSI (Read Committed Snapshot Isolation) stores old versions in TEMPDB
  Ghost records: deleted rows marked "ghost" — not in heap immediately
  Ghost cleanup thread runs asynchronously — no manual VACUUM needed
```

---

### Diagram 3 — Index Types: Decision Tree *(Tuesday + Wednesday Lab)*

```
  What is your query predicate?
  ┌──────────────────────────────────────────────────────────────────┐
  │                                                                  │
  │  Equality + Range (=, <, >, BETWEEN, LIKE 'prefix%')            │
  │  → B-Tree (DEFAULT) — best for OLTP point + range queries       │
  │     SQL Server: NONCLUSTERED B-Tree index (same algorithm)       │
  │                                                                  │
  │  JSONB containment (@>, ?, ?|) / Array / Full-text search        │
  │  → GIN (Generalized Inverted Index) — multi-value per row       │
  │     SQL Server: Full-Text index / JSON_VALUE + B-Tree           │
  │                                                                  │
  │  Naturally ordered, mostly sequential data (time-series)         │
  │  → BRIN (Block Range INdex) — stores min/max per 128 pages      │
  │     Tiny size: 200 bytes vs 50MB B-Tree for 10M rows!           │
  │     SQL Server: Columnstore index achieves similar compression   │
  │                                                                  │
  │  Geospatial (ST_DWithin, ST_Intersects)                          │
  │  → GiST / SP-GiST — PostGIS GEOMETRY/GEOGRAPHY types            │
  │     SQL Server: Spatial index (geometry/geography types)         │
  │                                                                  │
  │  Exact equality only (=) — no ordering, no range                 │
  │  → Hash — faster than B-Tree for pure equality                  │
  │     SQL Server: Hash index (In-Memory OLTP tables only)         │
  │                                                                  │
  │  Selective predicate (WHERE status = 'PENDING')                  │
  │  → Partial Index — tiny, covers only matching rows              │
  │     SQL Server: Filtered Index (WITH WHERE clause) ← SAME!      │
  │                                                                  │
  │  Avoid heap fetch for hot query                                  │
  │  → Covering Index (INCLUDE cols) — Index-Only Scan              │
  │     SQL Server: INCLUDE clause in CREATE INDEX ← SAME syntax!   │
  └──────────────────────────────────────────────────────────────────┘

  Size comparison for 10M rows on created_at TIMESTAMPTZ:
  B-Tree index:  ~520 MB   (stores all key values + pointers)
  BRIN  index:   ~200 bytes (stores min/max per block range!)
  → Use BRIN for append-mostly time-series tables (ledger_entries)
  → Use B-Tree for random-access queries on created_at
```

---

### Diagram 4 — Event Sourcing + CQRS Architecture *(Monday Theory)*

```
  DDIA Ch.3 p.101 — Event Sourcing & CQRS

  COMMAND (write) side → immutable event log:
  ┌─────────────────────────────────────────────────────────────────┐
  │  User Request                                                   │
  │  "Reserve 2 seats for conference"                               │
  │        │                                                        │
  │        ▼ validate (enough seats? payment valid?)                │
  │  ┌─────────────────────────────────────────────────────────────┐│
  │  │  Event Log (append-only, immutable)                         ││
  │  │  [SeatsReserved{id:1,qty:2,price:100,ts:T1}]               ││
  │  │  [PaymentReceived{booking:1,amount:100,ts:T2}]             ││
  │  │  [SeatCanceled{id:1,reason:"no-show",ts:T3}]              ││
  │  │  Events are FACTS — past tense — never deleted              ││
  │  └─────────────────────────────────────────────────────────────┘│
  └─────────────────────────────────────────────────────────────────┘
          │  stream to materialized views (QUERY side)
          ├────────────────┬──────────────────┬──────────────────────
          ▼                ▼                  ▼
  ┌─────────────────┐ ┌──────────────┐ ┌──────────────────────────┐
  │  Booking Status │ │  Analytics   │ │   Badge Printer Files     │
  │  Read Model     │ │  Dashboard   │ │   (PDF generation)        │
  │  (PostgreSQL)   │ │  (ClickHouse)│ │   (S3 object storage)    │
  │  Optimized for  │ │  Optimized   │ │   Optimized for batch     │
  │  lookup by ID   │ │  for GROUP BY│ │   export                  │
  └─────────────────┘ └──────────────┘ └──────────────────────────┘

  Your Capstone 1 Financial Ledger IS event sourcing:
  ledger_entries table = immutable event log (append-only)
  accounts.balance    = materialized view (derived from events)
  Rule: balance can ALWAYS be recomputed from ledger_entries

  CQRS in your Spring Boot stack:
  Write side: PaymentService → INSERT ledger_entries + UPDATE accounts
  Read side:  BalanceQuery  → SELECT balance FROM accounts (read replica)
  Why separate: write = SERIALIZABLE isolation, read = READ COMMITTED
```

---

### Diagram 5 — GraphQL vs REST vs gRPC *(Monday Theory)*

```
  DDIA Ch.3 p.98 — GraphQL: Client-Specified Shape

  REST:                          GraphQL:
  GET /messages/1  → full msg    query { message(id:1) {
  GET /users/42    → full user     content sender { name } } }
  GET /replies/... → full tree   → single request, exact shape

  REST problem: over-fetching (all fields) + N+1 queries
  GraphQL solution: one request, client specifies exactly needed fields
  GraphQL limit: no recursive queries, no arbitrary conditions

  Your stack decision:
  ┌──────────────────────┬────────────────────────┬──────────────────┐
  │  Protocol            │  Best for              │  Use in capstones│
  ├──────────────────────┼────────────────────────┼──────────────────┤
  │  REST + JSON         │  Public APIs, browsers │  API Gateway     │
  │  GraphQL             │  Mobile frontends,UI   │  (future feature)│
  │  gRPC (Protobuf)     │  Service-to-service    │  Inter-svc comms │
  │  Kafka (Avro)        │  Event streaming       │  All capstones   │
  └──────────────────────┴────────────────────────┴──────────────────┘

  DDIA note: GraphQL limits queries to prevent DoS — no recursive
  queries unless explicitly exposed by server. This is why GraphQL
  cannot replace Kafka for event streaming — it has no push model.
```

---

### Diagram 6 — C4 Container: MVCC + Autovacuum Interaction *(Tuesday + Wednesday)*

```
┌──────────────────────────────────────────────────────────────────────────┐
│  PostgreSQL 16 Container — MVCC + Autovacuum Component View             │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  Backend Process (per connection)                                │   │
│  │  ├── SELECT: reads heap pages, checks xmin/xmax visibility      │   │
│  │  ├── UPDATE: marks old xmax=txnID + inserts new version         │   │
│  │  └── DELETE: marks xmax=txnID (row stays until VACUUM)          │   │
│  └─────────────────────────────┬────────────────────────────────────┘   │
│                                │ modifies shared_buffers pages           │
│  ┌─────────────────────────────▼────────────────────────────────────┐   │
│  │  Heap Pages in shared_buffers (8 KB each)                        │   │
│  │  ┌────────┐ ┌────────┐ ┌──────────┐ ┌──────────┐                │   │
│  │  │live tup│ │dead tup│ │ live tup │ │ dead tup │  ...            │   │
│  │  │xmax=0  │ │xmax=205│ │  xmax=0  │ │ xmax=400 │                │   │
│  │  └────────┘ └────────┘ └──────────┘ └──────────┘                │   │
│  └─────────────────────────────┬────────────────────────────────────┘   │
│                                │                                         │
│  ┌─────────────────────────────▼────────────────────────────────────┐   │
│  │  Autovacuum Launcher                                              │   │
│  │  Trigger: n_dead_tup > threshold + scale_factor × n_live_tup    │   │
│  │  Default: 50 + 0.2 × table_size (20% dead → vacuum triggered)   │   │
│  │  HOT tables: SET autovacuum_vacuum_scale_factor = 0.01          │   │
│  │                                                                  │   │
│  │  VACUUM worker:                                                  │   │
│  │  1. Scan heap → find dead tuples (xmax committed, no readers)   │   │
│  │  2. Scan indexes → remove entries pointing to dead tuples        │   │
│  │  3. Mark freed space in FSM (Free Space Map)                     │   │
│  │  4. Update Visibility Map (all-visible bit per page)             │   │
│  │  5. Advance relfrozenxid (XID wraparound prevention)             │   │
│  └─────────────────────────────┬────────────────────────────────────┘   │
│                                │                                         │
│  ┌─────────────────────────────▼────────────────────────────────────┐   │
│  │  Results:                                                         │   │
│  │  FSM updated → free space available for new INSERTs             │   │
│  │  Visibility Map → enables Index-Only Scans (skip heap fetch)     │   │
│  │  XID age reset → prevents XID wraparound database crash         │   │
│  │  File NOT shrunk! (VACUUM FULL needed — takes AccessExclLock)    │   │
│  └──────────────────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────┘

  SQL Server equivalent:
  ├── Row versioning in tempdb (not in heap) → no dead tuples in table!
  ├── Ghost cleanup thread → removes ghost records asynchronously
  ├── No VACUUM needed → no autovacuum tuning required
  └── Trade-off: tempdb I/O under high UPDATE load (version store growth)
```

---

### Diagram 7 — PostgreSQL vs SQL Server: Week 2 Concept Mapping *(Friday Lab)*

```
┌────────────────────────────┬──────────────────────────┬────────────────────────────┐
│  Concept                   │  PostgreSQL 16            │  SQL Server 2022           │
├────────────────────────────┼──────────────────────────┼────────────────────────────┤
│  MVCC mechanism            │  xmin/xmax in heap rows  │  Row versioning in tempdb  │
│  Old version storage       │  In-place (heap page)    │  Version store in tempdb   │
│  Dead tuple cleanup        │  VACUUM (manual/auto)    │  Ghost cleanup thread      │
│  Bloat observation         │  pgstattuple()           │  sys.dm_db_index_phys_stat │
│                            │  n_dead_tup              │  ghost_record_count        │
│  Isolation default         │  READ COMMITTED          │  READ COMMITTED (locked)   │
│  Snapshot isolation        │  REPEATABLE READ (MVCC)  │  RCSI (snapshot in tempdb) │
│  Enable snapshot           │  Default (always on)     │  ALTER DB SET             │
│                            │                          │  READ_COMMITTED_SNAPSHOT ON│
│  B-Tree index              │  pageinspect             │  DBCC IND + DBCC PAGE     │
│  GIN index equivalent      │  CREATE INDEX USING GIN  │  Full-Text index           │
│                            │  (JSONB @> operator)     │  + JSON_VALUE B-Tree       │
│  BRIN index equivalent     │  CREATE INDEX USING BRIN │  Columnstore index (diff   │
│                            │  (time-series, 200 bytes)│  algorithm, similar goal)  │
│  Partial index             │  WHERE clause on index   │  Filtered index WHERE      │
│                            │                          │  clause ← IDENTICAL!       │
│  Covering index            │  CREATE INDEX … INCLUDE  │  CREATE INDEX … INCLUDE    │
│                            │                          │  ← IDENTICAL SYNTAX!       │
│  Index-Only Scan           │  Visibility Map required │  Bookmark lookup avoidance │
│  Autovacuum trigger        │  n_dead_tup threshold    │  No equivalent (tempdb)    │
│  XID wraparound            │  age(relfrozenxid) check │  No equivalent (int64 txn) │
│  HOT update                │  same page, unindexed col│  Row compression (similar) │
│  Bloat tool                │  pgstattuple extension   │  sys.dm_db_index_phys_stats│
│  JSONB storage             │  Binary JSONB, GIN index │  JSON (text), JSON_VALUE   │
│  Event sourcing support    │  Append-only table +     │  Append-only table +       │
│                            │  fillfactor=100, BRIN    │  fillfactor=100            │
│  Week 2 coverage           │  100%                    │  ~85% ✅                   │
└────────────────────────────┴──────────────────────────┴────────────────────────────┘

  Gaps: BRIN has no direct SQL Server equivalent (columnstore closest)
        pgstattuple dead tuple detail has no exact SQL Server match
        XID wraparound is PostgreSQL-specific (SQL Server uses 64-bit)
```

---

## Table of Contents

1. [Hour-by-Hour Weekly Schedule](#1-weekly-schedule)
2. [Monday — DDIA Ch.3 Data Models + Event Sourcing + CQRS (30m theory + 30m lab)](#2-monday)
3. [Tuesday — MVCC Internals + Dead Tuples + Isolation Levels (30m theory + 30m lab)](#3-tuesday)
4. [Wednesday — Index Types Deep Dive (30m theory + 30m lab)](#4-wednesday)
5. [Thursday — Full Lab: Index Benchmarking + 10K writes/sec (60m)](#5-thursday)
6. [Friday — SQL Server: RCSI, Ghost Records, Columnstore (60m)](#6-friday)
7. [Key Tradeoffs to Internalize](#7-key-tradeoffs)
8. [Week 2 Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬──────────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                         │
├──────────┼────────────────┼──────────────────────────────────────────────────┤
│  Monday  │  30m theory +  │  DDIA Ch.3: Data Models, GraphQL, Event Sourcing │
│          │  30m lab       │  CQRS; JSONB table + GIN index lab               │
├──────────┼────────────────┼──────────────────────────────────────────────────┤
│  Tuesday │  30m theory +  │  DDIA Ch.4: MVCC, xmin/xmax/ctid, dead tuples   │
│          │  30m lab       │  Isolation levels; pageinspect + autovacuum lab  │
├──────────┼────────────────┼──────────────────────────────────────────────────┤
│  Wednesday│  30m theory + │  All index types: BRIN, Hash, Partial, Covering  │
│           │  30m lab      │  Index size comparison + query plan observation  │
├──────────┼────────────────┼──────────────────────────────────────────────────┤
│  Thursday│  Full 60m lab  │  Index benchmark: all types vs. table scan       │
│          │                │  10K writes/sec target + pgstattuple bloat obs.  │
├──────────┼────────────────┼──────────────────────────────────────────────────┤
│  Friday  │  Full 60m SQL  │  SQL Server: RCSI, ghost records, columnstore,   │
│          │  Server lab    │  filtered index, covering index, JSON queries     │
└──────────┴────────────────┴──────────────────────────────────────────────────┘
```

---

## 2. Monday

### Theory (30 min) — DDIA Ch.3: Data Models, GraphQL, Event Sourcing, CQRS

#### 2.1 Data Model Landscape — DDIA Ch.3

DDIA 2nd edition restructures Ch.3 (formerly Ch.2) to add **GraphQL** and **Event Sourcing/CQRS** as first-class topics. The core insight:

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Data Model Landscape (DDIA Ch.3)                                        │
│                                                                          │
│  RELATIONAL (SQL):                                                       │
│  Normalised tables, explicit JOINs, schema enforced                     │
│  Strong consistency, mature tooling                                      │
│  Best for: OLTP with complex relationships                               │
│  Your stack: PostgreSQL, SQL Server                                      │
│                                                                          │
│  DOCUMENT (JSON/BSON):                                                   │
│  Schema-flexible, self-contained documents, no JOINs needed             │
│  Best for: object-like data where you always read the whole document     │
│  Your stack: PostgreSQL JSONB column = relational + document in one     │
│                                                                          │
│  GRAPH:                                                                  │
│  Vertices + edges, recursive traversals, Cypher/SPARQL queries           │
│  Best for: social networks, fraud rings, recommendation engines          │
│  Your stack: use only if relationships ARE the primary query type        │
│                                                                          │
│  COLUMN-ORIENTED:                                                        │
│  Store data by column, compress heavily, vectorized scanning            │
│  Best for: OLAP aggregations over many rows                             │
│  Your stack: ClickHouse (Phase 3), Azure Synapse Analytics              │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 2.2 Event Sourcing + CQRS — New in DDIA 2nd Edition (Ch.3 p.101)

This section is brand new and directly relevant to Capstone 1 (Financial Ledger) and Capstone 3 (Commerce Saga):

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Event Sourcing Core Principle (DDIA Ch.3 p.102)                         │
│                                                                          │
│  Traditional:                                                            │
│  UPDATE orders SET status='COMPLETED' WHERE id=1                         │
│  → Old state GONE. Why did it change? Unknown. Audit log? Extra table.  │
│                                                                          │
│  Event Sourcing:                                                         │
│  INSERT INTO order_events VALUES (1, 'OrderCompleted', ..., now())       │
│  → Every state change is a FACT stored as an immutable event             │
│  → Current state = FOLD over all events for entity                       │
│  → You can REPLAY events to any point in time                           │
│  → Bug in view code? Delete view, recompute. Events are source of truth │
│                                                                          │
│  CQRS (Command Query Responsibility Segregation):                        │
│  Write side: append events to log (optimised for fast sequential write)  │
│  Read side:  maintain materialised views (optimised for each query shape)│
│                                                                          │
│  Your ledger_entries table IS an event log:                             │
│  INSERT INTO ledger_entries (account_id, amount, type, ...) → event      │
│  accounts.balance = materialized view, derived from events               │
│  If corrupted: recompute balance by summing ledger_entries               │
│                                                                          │
│  GDPR tension (DDIA Ch.3 p.104):                                        │
│  "Right to be forgotten" vs immutable event log                          │
│  Solutions: crypto-shredding (delete encryption key), separate PII log  │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 2.3 GraphQL — New in DDIA 2nd Edition (Ch.3 p.98)

```
DDIA's key observations on GraphQL:
1. Client specifies EXACT shape of response — no over-fetching
2. Intentionally LIMITED — no recursive queries, no arbitrary conditions
   Why? Queries come from untrusted sources (mobile apps) — DoS prevention
3. GraphQL can sit on top of any DB — relational, document, or graph
4. Cost: authorization + rate limiting + N+1 query problem to manage

Your API decision for capstones:
├── REST:     external-facing APIs (API Gateway → services)
├── gRPC:     internal service-to-service (lower overhead, typed)
├── GraphQL:  if you add a mobile frontend later (future iteration)
└── Kafka:    service-to-service async events (primary Capstone pattern)
```

---

### Lab (30 min) — JSONB + GIN Index + Event Sourcing Schema

```sql
docker exec -it pg-primary psql -U ddia -d labdb

-- ① JSONB column — document model inside relational table
ALTER TABLE lab.orders
    ADD COLUMN IF NOT EXISTS metadata JSONB;

-- Populate with event-sourcing-style metadata
UPDATE lab.orders
SET metadata = jsonb_build_object(
    'channel',     (ARRAY['web','mobile','pos'])[floor(random()*3+1)],
    'promo_code',  CASE WHEN random() < 0.3 THEN 'SALE10' ELSE NULL END,
    'items',       jsonb_build_array(
                     jsonb_build_object('sku','ITEM-'||(random()*100)::INT,
                                        'qty', (random()*5+1)::INT)
                   ),
    'ip_region',   (ARRAY['asia','europe','americas'])[floor(random()*3+1)]
);

-- ② GIN index — enables containment queries on JSONB
CREATE INDEX IF NOT EXISTS idx_orders_metadata_gin
    ON lab.orders USING GIN (metadata);

-- ③ GIN query: @> containment operator
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders
WHERE metadata @> '{"channel": "mobile"}';
-- Should use: Bitmap Index Scan on idx_orders_metadata_gin

EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders
WHERE metadata @> '{"promo_code": "SALE10"}';

-- ④ Event sourcing schema — immutable event log
CREATE TABLE IF NOT EXISTS lab.order_events (
    event_id       UUID         NOT NULL DEFAULT gen_random_uuid(),
    order_id       BIGINT       NOT NULL,
    event_type     VARCHAR(50)  NOT NULL,  -- 'OrderCreated', 'PaymentReceived'
    event_data     JSONB        NOT NULL,
    event_version  INT          NOT NULL DEFAULT 1,
    occurred_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, occurred_at)
) PARTITION BY RANGE (occurred_at);

-- append-only → fillfactor=100, BRIN on time column
CREATE TABLE lab.order_events_2025_05
    PARTITION OF lab.order_events
    FOR VALUES FROM ('2025-05-01') TO ('2025-06-01')
    WITH (fillfactor = 100);

CREATE INDEX idx_order_events_brin
    ON lab.order_events_2025_05 USING BRIN (occurred_at)
    WITH (pages_per_range = 32);

-- Insert events (append-only — never UPDATE or DELETE)
INSERT INTO lab.order_events (order_id, event_type, event_data)
VALUES
    (1, 'OrderCreated',     '{"amount":999.99,"status":"PENDING"}'),
    (1, 'PaymentReceived',  '{"payment_id":"pay-001","method":"card"}'),
    (1, 'OrderShipped',     '{"tracking":"TRK-123","carrier":"DHL"}'),
    (2, 'OrderCreated',     '{"amount":250.00,"status":"PENDING"}'),
    (2, 'OrderCancelled',   '{"reason":"customer_request","refund":true}');

-- Compute current state from events (CQRS read side)
SELECT
    order_id,
    MAX(occurred_at) AS last_event_time,
    (array_agg(event_type ORDER BY occurred_at DESC))[1] AS current_status,
    count(*) AS total_events
FROM lab.order_events
GROUP BY order_id;
```

---

## 3. Tuesday

### Theory (30 min) — DDIA Ch.4 MVCC: xmin, xmax, ctid

#### 3.1 MVCC Mechanics — Reading System Columns

```sql
-- See MVCC system columns directly
SELECT
    xmin,   -- transaction ID that created this version
    xmax,   -- transaction ID that deleted/updated (0 = still alive)
    ctid,   -- physical location: (page_number, slot_number)
    order_id, status
FROM lab.orders
LIMIT 5;

-- ctid = (0, 1): page 0, slot 1 — tells you the physical location
-- xmin = 502:    transaction 502 created this row
-- xmax = 0:      no one has deleted/updated → row is LIVE
```

#### 3.2 MVCC and Isolation Levels

```
┌──────────────────────────────────────────────────────────────────────────┐
│  PostgreSQL Isolation Levels — DDIA Ch.7 foundation                     │
│                                                                          │
│  READ COMMITTED (default):                                               │
│  Each statement sees a fresh snapshot of committed data                 │
│  Non-repeatable reads possible — different results within same txn      │
│  Best for: OLTP reads that don't need consistent view across statements  │
│                                                                          │
│  REPEATABLE READ (snapshot isolation):                                   │
│  Snapshot taken at BEGIN — same data seen throughout transaction         │
│  Phantom reads prevented in PostgreSQL (unlike SQL standard)             │
│  Write skew possible — only SERIALIZABLE prevents this                  │
│  Best for: analytical queries needing consistent snapshot                │
│                                                                          │
│  SERIALIZABLE (SSI — Serializable Snapshot Isolation):                   │
│  Detects write skew via predicate locking                               │
│  May abort transactions on conflict → retry required                    │
│  Best for: financial ledger where write skew unacceptable               │
│  Capstone 1: use SERIALIZABLE for balance check + debit                 │
│                                                                          │
│  SQL Server isolation comparison:                                        │
│  READ COMMITTED → uses locks by default (blocks concurrent readers!)    │
│  RCSI (READ_COMMITTED_SNAPSHOT ON) → uses row versioning (like PG)     │
│  SNAPSHOT isolation → explicit BEGIN TRANSACTION WITH SNAPSHOT          │
│  Key difference: PG MVCC = zero read-write blocking by default          │
│                  SQL Server with locks = readers block writers!         │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### Lab (30 min) — MVCC Observation + Dead Tuple Measurement

```sql
-- ① Open Session A and observe MVCC in flight
-- Session A:
BEGIN;
SELECT txid_current() AS my_txid;  -- note: e.g., 502

-- ② Session B (open second terminal): update the same row
-- docker exec -it pg-primary psql -U ddia -d labdb
BEGIN;
UPDATE lab.orders SET status='COMPLETED' WHERE order_id = 1;
COMMIT;

-- ③ Back in Session A (READ COMMITTED):
SELECT xmin, xmax, ctid, status FROM lab.orders WHERE order_id = 1;
-- Sees: new committed value (COMPLETED)
-- xmin = txid of session B's txn, xmax = 0 (new version is live)
COMMIT;

-- ④ Generate dead tuples intentionally
-- Disable autovacuum temporarily for observation
ALTER TABLE lab.orders SET (autovacuum_enabled = false);

-- Run 50K updates (generates 50K dead tuples)
UPDATE lab.orders
SET status = 'PROCESSING'
WHERE order_id IN (SELECT order_id FROM lab.orders LIMIT 50000);

-- ⑤ Measure dead tuple bloat
SELECT
    relname,
    n_live_tup,
    n_dead_tup,
    round(n_dead_tup * 100.0 /
          nullif(n_live_tup + n_dead_tup, 0), 1)  AS dead_pct,
    pg_size_pretty(pg_relation_size(relid))        AS table_size
FROM pg_stat_user_tables
WHERE relname = 'orders';
-- Expected: dead_pct ≈ 33% (50K dead / 150K total)

-- ⑥ Use pgstattuple for precise bloat analysis
SELECT
    table_len,
    tuple_count      AS live_tuples,
    dead_tuple_count AS dead_tuples,
    dead_tuple_percent,
    free_space,
    free_percent
FROM pgstattuple('lab.orders');

-- ⑦ Run VACUUM VERBOSE and observe phases
VACUUM VERBOSE lab.orders;
-- Phase 1: scanning heap for dead tuples
-- Phase 2: vacuuming indexes
-- Phase 3: reclaiming heap
-- Output: "removed N dead row versions in M pages"

-- ⑧ Verify dead tuples reclaimed
SELECT n_dead_tup, pg_size_pretty(pg_relation_size(relid)) AS size
FROM pg_stat_user_tables WHERE relname = 'orders';
-- dead_tup = 0, BUT table size unchanged (FSM updated, not file shrunk)

-- ⑨ Re-enable autovacuum
ALTER TABLE lab.orders SET (autovacuum_enabled = true);

-- ⑩ HOT update verification
-- fillfactor=70 on accounts means 30% free space → HOT updates possible
CREATE TABLE IF NOT EXISTS lab.accounts (
    account_id  BIGSERIAL PRIMARY KEY,
    balance     NUMERIC(20,6) NOT NULL DEFAULT 0,
    status      VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    version     BIGINT NOT NULL DEFAULT 0
) WITH (fillfactor = 70);

INSERT INTO lab.accounts (balance)
SELECT (random()*100000)::NUMERIC(20,6)
FROM generate_series(1,100000);

-- Update balance (not indexed) → should be HOT
UPDATE lab.accounts SET balance = balance - 1 WHERE account_id <= 10000;

-- Verify HOT ratio
SELECT
    relname,
    n_tup_hot_upd,
    n_tup_upd,
    round(n_tup_hot_upd::numeric / nullif(n_tup_upd,0) * 100, 1)
        AS hot_upd_pct   -- target > 80%
FROM pg_stat_user_tables
WHERE relname = 'accounts';
```

---

## 4. Wednesday

### Theory (30 min) — DDIA Ch.4: All Index Types

#### 4.1 LSM-Tree vs B-Tree (DDIA Ch.4 continued from Week 1)

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Write Amplification — DDIA Ch.4 Core Concept                           │
│                                                                          │
│  B-Tree write amplification:                                             │
│  INSERT one row → 1 heap write + N index writes (one per index)         │
│  UPDATE one row → 1 MVCC dead tuple + N index updates (or HOT if lucky) │
│  Typical: 2–5× write amplification vs raw sequential write               │
│                                                                          │
│  LSM-Tree write amplification:                                           │
│  All writes → MemTable → SSTable → background compaction across levels  │
│  Typical: 10–30× write amplification (but fully SEQUENTIAL!)            │
│  Why used: sequential I/O on NVMe >> random I/O on spinning disk        │
│            For write-heavy ingest, LSM wins on throughput               │
│                                                                          │
│  Your stack:                                                             │
│  PostgreSQL (B-Tree): OLTP — predictable p99, strong transaction support│
│  ClickHouse (MergeTree / LSM variant): OLAP analytics ingest            │
│  Kafka Streams state (RocksDB / LSM): per-partition state stores        │
│  Rule: don't use LSM for financial ledger (p99 spikes during compaction)│
└──────────────────────────────────────────────────────────────────────────┘
```

---

### Lab (30 min) — All Index Types Compared

```sql
-- ① Create all index types on a shared test table
-- Use the orders table from previous days

-- B-Tree (default) on customer_id
CREATE INDEX IF NOT EXISTS idx_orders_customer_btree
    ON lab.orders (customer_id);

-- GIN on JSONB metadata (already created Monday)
-- idx_orders_metadata_gin

-- BRIN on created_at (naturally ordered time data)
CREATE INDEX IF NOT EXISTS idx_orders_created_brin
    ON lab.orders USING BRIN (created_at)
    WITH (pages_per_range = 64);

-- Hash on status (equality only, no range)
CREATE INDEX IF NOT EXISTS idx_orders_status_hash
    ON lab.orders USING HASH (status);

-- Partial index: only PENDING orders (small, focused)
CREATE INDEX IF NOT EXISTS idx_orders_pending_partial
    ON lab.orders (created_at, customer_id)
    WHERE status = 'PENDING';

-- Covering index: include amount to avoid heap fetch
CREATE INDEX IF NOT EXISTS idx_orders_cover
    ON lab.orders (customer_id)
    INCLUDE (amount, status, created_at);

-- ② Compare index sizes — this proves DDIA's write amplification point
SELECT
    indexname,
    pg_size_pretty(pg_relation_size(indexname::text)) AS index_size,
    idx_scan                                           AS scans_used
FROM pg_stat_user_indexes
WHERE schemaname = 'lab' AND tablename = 'orders'
ORDER BY pg_relation_size(indexname::text) DESC;

-- Expected approximate sizes for 1M rows:
-- idx_orders_customer_btree:  ~22 MB   (full key + pointer per row)
-- idx_orders_cover:           ~35 MB   (larger: INCLUDE adds cols)
-- idx_orders_metadata_gin:    ~18 MB   (inverted, multiple entries per row)
-- idx_orders_created_brin:    ~200 bytes (!!!) min/max per block range
-- idx_orders_pending_partial: ~2 MB    (only PENDING rows)
-- idx_orders_status_hash:     ~12 MB   (hash buckets)

-- ③ Force specific scan types and compare
-- Hash equality (should use hash index):
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM lab.orders WHERE status = 'PENDING' LIMIT 100;

-- BRIN time range (should use BRIN — lossy but tiny):
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders
WHERE created_at >= now() - INTERVAL '30 days';
-- Look for: "Bitmap Index Scan on idx_orders_created_brin"
-- "Rows Removed by Recheck" = lossy BRIN returns extra pages, rechecked

-- Index-Only Scan using covering index:
EXPLAIN (ANALYZE, BUFFERS)
SELECT customer_id, amount, status
FROM lab.orders
WHERE customer_id = 42;
-- Should show: "Index Only Scan" = no heap fetch
-- Buffers: shared hit = ~3 (index only) vs ~8 (index + heap)

-- GIN containment:
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders
WHERE metadata @> '{"channel": "mobile", "ip_region": "asia"}';
-- Should use: Bitmap Index Scan on idx_orders_metadata_gin

-- ④ Partial index vs full index
-- Query that matches partial index predicate:
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM lab.orders
WHERE status = 'PENDING'
  AND created_at >= now() - INTERVAL '7 days'
LIMIT 50;
-- Should prefer idx_orders_pending_partial (tiny, fast)
```

---

## 5. Thursday

### Full Lab (60 min) — 10K Writes/sec Benchmark + Bloat Analysis

#### Part A: 10K Writes/sec Target (25 min)

```bash
# ① Custom pgbench script simulating event-sourcing writes
cat > /tmp/event_bench.sql << 'EOF'
\set order_id random(1, 100000)
\set amount random(100, 50000)
\set event_type_idx random(1, 4)

BEGIN;
-- Append-only event (event sourcing pattern)
INSERT INTO lab.order_events (order_id, event_type, event_data)
VALUES (
    :order_id,
    CASE :event_type_idx
        WHEN 1 THEN 'OrderUpdated'
        WHEN 2 THEN 'PaymentReceived'
        WHEN 3 THEN 'OrderShipped'
        ELSE 'StatusChanged'
    END,
    jsonb_build_object('amount', :amount, 'ts', now())
);

-- Balance update (OLTP pattern)
UPDATE lab.accounts
SET balance = balance - (:amount::NUMERIC / 100),
    version = version + 1
WHERE account_id = (:order_id % 100000) + 1;
COMMIT;
EOF

# ② Run 10K TPS target
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 100 -j 8 -T 120 -r \
  -f /tmp/event_bench.sql \
  2>&1 | tee /tmp/week2_10k_benchmark.txt

docker cp pg-primary:/tmp/week2_10k_benchmark.txt \
  C:\ddia-study\week2\results\benchmark_10k_tps.txt
```

#### Part B: Live Index Bloat Observation (20 min)

```sql
-- ① Observe index bloat after writes
SELECT
    indexrelname                                    AS index_name,
    pg_size_pretty(pg_relation_size(indexrelid))   AS index_size,
    idx_scan,
    idx_tup_read,
    idx_tup_fetch
FROM pg_stat_user_indexes
WHERE schemaname = 'lab'
ORDER BY pg_relation_size(indexrelid) DESC;

-- ② pgstattuple on index to see index bloat
SELECT
    version,
    tree_level,
    index_size,
    leaf_pages,
    empty_pages,         -- wasted pages after deletions
    deleted_pages,       -- pages freed but not reused yet
    avg_leaf_density,    -- target: > 70% for healthy index
    leaf_fragmentation   -- target: < 10% for sequential scans
FROM pgstatindex('idx_orders_customer_btree');

-- ③ pg_stat_statements — top queries by total time
SELECT
    left(query, 80)               AS query_preview,
    calls,
    round(total_exec_time::numeric, 0) AS total_ms,
    round(mean_exec_time::numeric, 2)  AS avg_ms,
    rows
FROM pg_stat_statements
WHERE query NOT LIKE '%pg_stat%'
ORDER BY total_exec_time DESC
LIMIT 10;
-- Identify: which queries consume most time?
-- Action: add or improve index for top offenders
```

#### Part C: EXPLAIN BUFFERS Habit (15 min)

```sql
-- Run this after every significant schema/index change
-- Compare Buffers: shared hit vs read

-- Before index:
SET enable_indexscan = off;
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM lab.orders WHERE customer_id = 42 LIMIT 100;
-- Seq Scan: Buffers: shared hit=LARGE_NUMBER

-- After covering index:
RESET enable_indexscan;
EXPLAIN (ANALYZE, BUFFERS)
SELECT customer_id, amount, status FROM lab.orders WHERE customer_id = 42;
-- Index Only Scan: Buffers: shared hit=3-4 (dramatically less!)

-- Save the difference as "index impact" in results file
```

**Results template (`C:\ddia-study\week2\results\week2_summary.txt`):**

```
═══════════════════════════════════════════════════════════════
  Week 2 Results Summary
  Date: May 30, 2025
═══════════════════════════════════════════════════════════════
10K WRITES/SEC TARGET:
  Achieved TPS:           ___ (target: 10,000)
  p50 latency:            ___ ms
  p99 latency:            ___ ms

INDEX SIZE COMPARISON (1M rows):
  B-Tree (customer_id):   ___ MB
  Covering (+ INCLUDE):   ___ MB
  GIN (JSONB metadata):   ___ MB
  BRIN (created_at):      ___ bytes  (!!!)
  Partial (PENDING only): ___ MB
  Hash (status):          ___ MB

MVCC DEAD TUPLE OBSERVATION:
  Dead tuples generated:  50,000
  Dead tuple %:           ___% (expected: ~33%)
  After VACUUM:           0 dead tuples ✅
  Table size after VACUUM: same (file NOT shrunk)

HOT UPDATE RATIO:
  n_tup_hot_upd / n_tup_upd: ___% (target: > 80%)

BUFFER HIT RATIO:
  After warm-up:          ___% (target: > 99%)

QUERY IMPACT:
  Seq scan (no index):    ___ ms
  B-Tree point query:     ___ ms
  Index-Only Scan:        ___ ms (fastest — no heap fetch)
═══════════════════════════════════════════════════════════════
```

---

## 6. Friday

### Full Lab (60 min) — SQL Server RCSI, Ghost Records, Columnstore, JSON

#### 6.1 Enable RCSI (Row Versioned Read Committed) (10 min)

```sql
-- Connect to SQL Server via Azure Data Studio
-- Server: localhost,1433  User: sa  Password: Ddia@Lab2025!

USE master;
GO

-- Enable Read Committed Snapshot Isolation (= PostgreSQL default MVCC behaviour)
-- This is OFF by default in SQL Server — unlike PostgreSQL!
ALTER DATABASE ddia_lab SET READ_COMMITTED_SNAPSHOT ON;
GO

-- Verify
SELECT name, is_read_committed_snapshot_on
FROM sys.databases
WHERE name = 'ddia_lab';
-- is_read_committed_snapshot_on = 1 ✅

-- Now: readers do NOT block writers (uses tempdb row versioning)
-- Without RCSI: a long-running SELECT holds shared locks → blocks UPDATEs!
-- DDIA Ch.4 insight: SQL Server needs explicit opt-in for MVCC-style reads

USE ddia_lab;
GO
```

#### 6.2 Ghost Records — SQL Server's Dead Tuple Equivalent (10 min)

```sql
-- SQL Server stores deleted row markers as "ghost records"
-- Unlike PostgreSQL dead tuples (in-heap), ghost records are cleaned
-- by a background Ghost Cleanup Thread asynchronously

-- ① Generate ghost records
DELETE FROM dbo.orders WHERE order_id <= 50000;
GO

-- ② Observe ghost records (SQL Server equivalent of n_dead_tup)
SELECT
    OBJECT_NAME(i.object_id) AS table_name,
    i.name                   AS index_name,
    s.ghost_record_count,    -- ghost records (dead, awaiting cleanup)
    s.record_count,          -- live records
    s.avg_record_size_in_bytes,
    s.avg_fragmentation_in_percent  -- fragmentation from deletes
FROM sys.dm_db_index_physical_stats(
    DB_ID('ddia_lab'),
    OBJECT_ID('dbo.orders'),
    NULL, NULL, 'DETAILED'
) s
JOIN sys.indexes i ON s.object_id = i.object_id
                   AND s.index_id = i.index_id;
-- ghost_record_count > 0 immediately after DELETE
-- Will be cleaned by Ghost Cleanup Thread (similar to PostgreSQL VACUUM)

-- ③ Compare with PostgreSQL equivalent:
-- PostgreSQL: SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname='orders'
-- SQL Server: ghost_record_count from dm_db_index_physical_stats
-- Both measure "logically deleted, physically present" rows
```

#### 6.3 Columnstore Index — SQL Server's BRIN-class Analytics Index (15 min)

```sql
-- ① Create analytics-focused columnstore index
-- Columnstore = column-oriented storage, ideal for aggregations
-- (Closest SQL Server concept to PostgreSQL BRIN for time-series analytics)

CREATE NONCLUSTERED COLUMNSTORE INDEX idx_orders_columnstore
    ON dbo.orders (created_at, customer_id, amount, status);
GO

-- ② Compare query performance: B-Tree vs Columnstore
SET STATISTICS IO ON;
SET STATISTICS TIME ON;

-- Aggregation query — columnstore wins dramatically
SELECT
    CAST(created_at AS DATE) AS order_date,
    count(*)                  AS order_count,
    SUM(amount)               AS daily_revenue
FROM dbo.orders
WHERE created_at >= DATEADD(DAY, -90, SYSDATETIME())
GROUP BY CAST(created_at AS DATE)
ORDER BY order_date;

SET STATISTICS IO OFF;
SET STATISTICS TIME OFF;

-- The actual execution plan will show:
-- "Columnstore Index Scan" vs "Index Seek" (B-Tree)
-- Columnstore: typically 10-100× faster for aggregations
-- B-Tree: faster for point queries (single row lookup)

-- ③ Index size comparison
SELECT
    i.name              AS index_name,
    i.type_desc         AS index_type,
    SUM(a.total_pages) * 8 / 1024 AS size_mb
FROM sys.indexes i
JOIN sys.partitions p ON i.object_id = p.object_id
                      AND i.index_id = p.index_id
JOIN sys.allocation_units a ON p.partition_id = a.container_id
WHERE i.object_id = OBJECT_ID('dbo.orders')
GROUP BY i.name, i.type_desc
ORDER BY size_mb DESC;
-- Columnstore significantly smaller than equivalent B-Tree for same data
```

#### 6.4 Filtered Index + Covering Index (10 min)

```sql
-- ④ Filtered index = PostgreSQL partial index (IDENTICAL concept)
CREATE INDEX idx_orders_pending_filtered
    ON dbo.orders (created_at, customer_id)
    WHERE status = 'PENDING';  -- same as PostgreSQL WHERE clause!
GO

-- ⑤ Covering index with INCLUDE = PostgreSQL INCLUDE (IDENTICAL syntax!)
CREATE INDEX idx_orders_customer_covering
    ON dbo.orders (customer_id)
    INCLUDE (amount, status, created_at);  -- same syntax as PostgreSQL!
GO

-- ⑥ Verify filtered index used
SET STATISTICS IO ON;
SELECT * FROM dbo.orders
WHERE status = 'PENDING'
  AND created_at >= DATEADD(DAY, -7, SYSDATETIME())
LIMIT 50;
SET STATISTICS IO OFF;
-- Execution plan should show: Index Seek on idx_orders_pending_filtered
```

#### 6.5 JSON Support in SQL Server (10 min)

```sql
-- SQL Server stores JSON as VARCHAR/NVARCHAR (text, not binary)
-- PostgreSQL stores JSONB as binary — more efficient
-- SQL Server: no native GIN equivalent for JSON containment

-- ⑦ Add JSON column
ALTER TABLE dbo.orders ADD metadata NVARCHAR(MAX);
GO

-- Populate
UPDATE dbo.orders
SET metadata = '{"channel":"web","promo_code":"SALE10"}'
WHERE order_id % 3 = 0;
GO

-- ⑧ Query JSON with JSON_VALUE (single scalar extraction)
SELECT
    order_id,
    JSON_VALUE(metadata, '$.channel')    AS channel,
    JSON_VALUE(metadata, '$.promo_code') AS promo_code
FROM dbo.orders
WHERE JSON_VALUE(metadata, '$.channel') = 'web'
  AND metadata IS NOT NULL;

-- ⑨ Create computed column + B-Tree index on extracted JSON value
-- (SQL Server workaround for missing GIN-style JSON index)
ALTER TABLE dbo.orders
    ADD channel_extracted AS JSON_VALUE(metadata, '$.channel') PERSISTED;
GO

CREATE INDEX idx_orders_channel
    ON dbo.orders (channel_extracted)
    WHERE channel_extracted IS NOT NULL;
GO

-- Compare with PostgreSQL GIN:
-- PostgreSQL: CREATE INDEX ... USING GIN (metadata) → @> works
-- SQL Server: must create computed column + B-Tree → only exact scalar match
-- PostgreSQL JSONB is significantly more powerful for JSON querying

-- ⑩ Isolation level comparison
BEGIN TRANSACTION;
-- With RCSI ON: this SELECT is non-blocking (uses row versioning like PG)
SELECT * FROM dbo.orders WHERE order_id = 1;
-- Without RCSI: this SELECT would acquire shared locks → blocks concurrent UPDATEs
ROLLBACK;
```

---

## 7. Key Tradeoffs

**Event Sourcing solves auditability at the cost of read complexity.** An immutable event log is the single source of truth — you can always recompute any materialised view by replaying events. The trade-off: current state requires folding over all events, which is why you need materialised views (CQRS). For a financial ledger, this is the correct architecture — regulatory compliance requires an immutable audit trail.

**BRIN is the most misunderstood index type.** A BRIN index on `created_at` for 10M rows is 200 bytes vs 520 MB for a B-Tree. It's not lossless — it returns all pages in a block range and the heap is rechecked. For queries that match > 0.1% of rows (like "last 30 days" time ranges), BRIN wins on I/O because it reads far fewer pages than a B-Tree would traverse. For single-row point lookups on `created_at`, B-Tree is faster.

**PostgreSQL MVCC vs SQL Server RCSI — same goal, radically different storage.** PostgreSQL stores every row version directly in the heap alongside live tuples (dead tuples accumulate, VACUUM reclaims). SQL Server (with RCSI) stores old versions in tempdb — the main table has no dead tuples, but tempdb I/O increases under heavy UPDATE load. PostgreSQL approach: bloat is visible and measurable (pgstattuple). SQL Server approach: tempdb growth is the signal (monitor version_store_reserved_page_count in dm_db_file_space_usage).

**GIN indexes have high write overhead.** GIN must maintain an inverted index — for JSONB with nested arrays, one INSERT may generate dozens of GIN entries. GIN is correct for JSONB containment queries on hot paths. Avoid GIN on columns that are updated frequently — the maintenance cost compounds. Use GIN only when JSONB containment (`@>`) or array overlap (`&&`) is genuinely in your hot query path.

**GraphQL is intentionally limited — it's not a database query language.** DDIA emphasises this: GraphQL has no recursive queries by design (prevents DoS). It's a client-facing API protocol, not a data model. Don't use it for service-to-service communication — use gRPC or Kafka events. Don't confuse GraphQL's JSON-shaped response with a document database model — the data can still be in a relational PostgreSQL schema.

**Partial indexes are underused, covering indexes are overused.** A partial index on `WHERE status = 'PENDING'` covers only 5% of rows — it's 20× smaller and faster than a full B-Tree. The mistake: adding INCLUDE to every index because "it avoids heap fetches." The cost: slower INSERT/UPDATE (every index updated), more storage, planner complexity. Rule: add INCLUDE only when the target query is provably hot and EXPLAIN shows heap fetch overhead.

---

## 8. Self-Assessment

1. You have a `ledger_entries` table with 10M rows and `autovacuum_vacuum_scale_factor = 0.2`. After 100K updates with no autovacuum run, `n_dead_tup = 100,000`. Calculate: at what point would autovacuum trigger? Why is 20% too high for a high-traffic OLTP table?

2. Explain what `ctid=(0,2)` means for a row. After an UPDATE, the old version has `xmax=205` and new version has `xmin=205`. A transaction with `txid=204` queries this row — which version does it see and why?

3. You have a `metadata JSONB` column with documents containing a `tags` array like `["fraud", "high-value"]`. Write the PostgreSQL query to find all rows where tags contains "fraud". Which index type must you create, and why can't a B-Tree answer this query?

4. Why does a BRIN index on `created_at` return "rows removed by recheck" in EXPLAIN? Is this a performance problem? When would BRIN be worse than a B-Tree on the same column?

5. SQL Server with default isolation level (READ COMMITTED, no RCSI) vs PostgreSQL READ COMMITTED: what is the fundamental difference? In which scenario does SQL Server block that PostgreSQL would not?

6. An `order_events` table uses `fillfactor=100` (append-only). An `accounts` table uses `fillfactor=70` (balance updated frequently). Explain why the HOT update ratio matters only for the accounts table, and what physical condition must be met for HOT to apply.

---

## 9. Further Reading

### DDIA 2nd Edition — Sections

| Pages | Topic | Priority |
|---|---|---|
| Ch.3 pp.98–100 | GraphQL — design, limitations, use cases | Medium |
| Ch.3 pp.101–106 | Event Sourcing + CQRS — full treatment | **Critical** |
| Ch.4 pp.107–135 | Storage engines — B-Tree, LSM, WAL, MVCC | **Critical** |
| Ch.4 pp.125–135 | Index types — covering, partial, BRIN, GIN | High |

### PostgreSQL Documentation
- [pageinspect](https://www.postgresql.org/docs/16/pageinspect.html) — `heap_page_items()` shows xmin/xmax/ctid for every slot
- [pgstattuple](https://www.postgresql.org/docs/16/pgstattuple.html) — dead_tuple_percent, free_percent
- [GIN Indexes](https://www.postgresql.org/docs/16/gin.html) — internals, multi-value entries, fastupdate
- [BRIN Indexes](https://www.postgresql.org/docs/16/brin.html) — pages_per_range tuning, correlation requirement
- [Partial Indexes](https://www.postgresql.org/docs/16/indexes-partial.html) — when to use, predicate matching
- [Row Exclusive Locks and HOT Updates](https://www.postgresql.org/docs/16/storage-hot.html)

### SQL Server Documentation
- [Row Versioning](https://learn.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-locking-and-row-versioning-guide) — RCSI internals, tempdb version store
- [Ghost Cleanup](https://learn.microsoft.com/en-us/sql/relational-databases/ghost-cleanup) — background thread, monitoring
- [Columnstore Indexes](https://learn.microsoft.com/en-us/sql/relational-databases/indexes/columnstore-indexes-overview) — segment compression, delta store
- [Filtered Indexes](https://learn.microsoft.com/en-us/sql/relational-databases/indexes/create-filtered-indexes) — partial index equivalent

### Deep-Dive Resources
- **"The Internals of PostgreSQL" Ch.5 (MVCC)** — Hironobu Suzuki (interdb.jp) — xmin/xmax visibility rules with page diagrams
- **"Event Sourcing" by Martin Fowler** — martinfowler.com — the pattern origin
- **"CQRS Journey"** — Microsoft patterns & practices — extensive worked example
- **"Understanding Dead Tuples and Bloat"** — depesz.com — practical autovacuum tuning guide
- **Paul Randal's blog** — sqlskills.com — ghost records and SQL Server internals

### Next Week Preview
Week 3 covers **DDIA Ch.5 Encoding & Evolution + Durable Execution (NEW in 2nd ed)**:
Avro schemas with Schema Registry, `FULL_TRANSITIVE` compatibility, Temporal workflow engine
as the implementation of Durable Execution (Ch.5 p.210), and Spring Boot schema evolution labs.
SQL Server: SQL Server Integration Services (SSIS) + JSON schema versioning patterns.
