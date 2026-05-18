# Week 1 — Trade-Offs, NFRs & Storage Engine Internals

> **Phase 1 | Dates: May 19–23 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.1 (Trade-Offs) + Ch.2 (NFRs) + Ch.4 (Storage Intro)**
> **Engines: PostgreSQL 16 (Mon–Thu labs) · SQL Server 2022 Developer (Friday dedicated lab)**
> **Baseline Target: 5K TPS pgbench | Buffer hit ratio > 99%**

---

## Table of Contents

1. [Hour-by-Hour Weekly Schedule](#1-hour-by-hour-weekly-schedule)
2. [Monday — Theory: DDIA Ch.1 Trade-Offs (30 min) + Lab: Environment Setup (30 min)](#2-monday)
3. [Tuesday — Theory: DDIA Ch.2 NFRs + Social Network Case Study (30 min) + Lab: B-Tree Internals (30 min)](#3-tuesday)
4. [Wednesday — Theory: Storage Engine Fundamentals (30 min) + Lab: WAL Deep Dive (30 min)](#4-wednesday)
5. [Thursday — Full Lab: pgbench Baseline + Buffer Pool Observation (60 min)](#5-thursday)
6. [Friday — SQL Server Lab: Docker Setup + Internal Equivalents (60 min)](#6-friday)
7. [PostgreSQL vs SQL Server — Week 1 Concept Comparison](#7-postgresql-vs-sql-server-comparison)
8. [Evidence to Collect](#8-evidence-to-collect)
9. [Key Tradeoffs to Internalize](#9-key-tradeoffs-to-internalize)
10. [Week 1 Self-Assessment](#10-week-1-self-assessment)
11. [Further Reading & External References](#11-further-reading--external-references)

---

## 1. Hour-by-Hour Weekly Schedule

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Week 1 — 1 Hour/Day, Mon–Fri, Weekends Off                             │
├──────────┬────────────────────────────────────────────────────────────── │
│  Day     │  Split          Content                                       │
├──────────┼───────────────────────────────────────────────────────────────│
│  Monday  │  30m Theory +   DDIA Ch.1: OLTP vs OLAP, Cloud Native,       │
│          │  30m Lab        Systems of Record; Docker + PostgreSQL setup  │
├──────────┼───────────────────────────────────────────────────────────────│
│  Tuesday │  30m Theory +   DDIA Ch.2: Social Network Fan-Out,           │
│          │  30m Lab        Percentiles, Metastable Failure;              │
│          │                 B-Tree internals with pageinspect             │
├──────────┼───────────────────────────────────────────────────────────────│
│  Wednesday│ 30m Theory +   DDIA Ch.4 intro: B-Tree vs LSM, WAL          │
│          │  30m Lab        pg_waldump: read actual WAL records           │
├──────────┼───────────────────────────────────────────────────────────────│
│  Thursday│  Full 60m Lab   pgbench 5K TPS baseline + Buffer Pool         │
│          │                 observation + EXPLAIN BUFFERS habit           │
├──────────┼───────────────────────────────────────────────────────────────│
│  Friday  │  Full 60m Lab   SQL Server 2022 Docker setup + B-Tree,       │
│          │  (SQL Server)   transaction log, buffer pool equivalents      │
└──────────┴───────────────────────────────────────────────────────────────┘
```

---

## 2. Monday

### Theory (30 min) — DDIA Ch.1: Trade-Offs in Data Systems Architecture

#### 2.1 The Foundational Split: OLTP vs OLAP

The second edition opens with a distinction the first edition buried in Chapter 3. This restructuring is deliberate — every architectural decision you make as an engineer flows from understanding which side of this line you are on.

```
┌──────────────────────────────────────────────────────────────────────────┐
│              OLTP vs OLAP — The Foundational Split                       │
│                        (DDIA Ch.1 Table 1-1)                             │
├────────────────────────┬────────────────────────┬────────────────────────┤
│  Property              │  OLTP (Operational)    │  OLAP (Analytical)     │
├────────────────────────┼────────────────────────┼────────────────────────┤
│  Main read pattern     │  Point queries by key  │  Aggregate over rows   │
│  Main write pattern    │  Individual CUD        │  Bulk ETL / streams    │
│  User type             │  End-user of app       │  Analyst / data sci.   │
│  Query type            │  Fixed, app-defined    │  Ad-hoc, exploratory   │
│  Dataset size          │  GB to TB              │  TB to PB              │
│  Storage layout        │  Row-oriented          │  Column-oriented       │
│  Latency target        │  < 50ms p99            │  Seconds to minutes    │
│  Your examples         │  PostgreSQL, SQL Server │  ClickHouse, BigQuery  │
├────────────────────────┴────────────────────────┴────────────────────────┤
│  HTAP (Hybrid): SingleStore, CockroachDB — both in one system            │
│  Product Analytics: Pinot, Druid, ClickHouse — OLAP at low latency      │
└──────────────────────────────────────────────────────────────────────────┘
```

**Architect's mapping to your Spring Boot stack:**

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Your System of Record (OLTP):                                           │
│  PostgreSQL primary → accounts, orders, ledger_entries                   │
│  Single authoritative version of truth                                   │
│  If any replica disagrees, PostgreSQL primary is correct by definition   │
│                                                                          │
│  Your Derived Data Systems:                                              │
│  PostgreSQL read replica  → stale reads acceptable for reports          │
│  Elasticsearch index      → rebuilt from PG if lost                      │
│  Redis cache              → rebuild from PG on cache miss                │
│  ClickHouse analytics     → rebuilt from Kafka CDC pipeline              │
│                                                                          │
│  Rule: Derived data lost → recreate from system of record.               │
│  This is WHY your outbox+Debezium pattern is correct:                    │
│  PostgreSQL is the SoR; Kafka/ES/CH are derived.                        │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 2.2 Cloud Native: Separation of Storage and Compute

```
┌──────────────────────────────────────────────────────────────────────────┐
│         Traditional vs Cloud Native Architecture                         │
│                                                                          │
│  Traditional (your Docker PostgreSQL):                                   │
│  ┌───────────────────────────┐                                           │
│  │  Single Container/Machine │                                           │
│  │  CPU + RAM (compute)      │                                           │
│  │  NVMe/HDD (storage) ←────┤ tightly coupled                          │
│  │  shared_buffers = cache   │                                           │
│  └───────────────────────────┘                                           │
│  Failure = lose both compute AND storage access                          │
│                                                                          │
│  Cloud Native (AWS Aurora / Azure SQL Hyperscale / Snowflake):          │
│  ┌─────────────────┐     ┌────────────────────────────────────┐          │
│  │  Compute Layer  │ ←── │  Storage Layer (S3 / Azure Blob)   │          │
│  │  CPU + RAM only │ RPC │  Durable, replicated independently  │          │
│  │  Stateless!     │     │  Scales independently of compute    │          │
│  └─────────────────┘     └────────────────────────────────────┘          │
│  Benefit: scale compute up/down without touching storage                 │
│  Benefit: compute failure = no data loss (storage unaffected)            │
│  Cost:    every storage read is a network call (latency!)                │
│                                                                          │
│  Your local Docker = Traditional.                                        │
│  Capstone cloud deployment targets = Cloud Native concepts.              │
│  Understanding why Aurora is faster than vanilla PG on EC2:             │
│  → It bypasses EBS (virtual disk) entirely, writes direct to S3          │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 2.3 Distributed vs Single-Node — The Decision Framework

```
┌──────────────────────────────────────────────────────────────────────────┐
│  DDIA Ch.1 p.20: "A simple single-threaded program on one machine        │
│  can outperform a cluster of 100 CPU cores for many workloads"           │
│                    (McSherry, Isard, Murray — COST paper 2015)           │
│                                                                          │
│  When you MUST go distributed:                                           │
│  ├── Inherent distribution: multiple users, multiple devices             │
│  ├── Fault tolerance: must survive one machine failing                   │
│  ├── Data exceeds single machine capacity (TB range)                     │
│  └── Legal: data residency laws (store Indian data in India)             │
│                                                                          │
│  When single-node is BETTER:                                             │
│  ├── Simpler to build, test, debug                                       │
│  ├── No network partition problems                                        │
│  ├── No distributed transaction complexity                               │
│  └── DuckDB + SQLite handle GB-scale analytics on one machine            │
│                                                                          │
│  Phase 1 of this study (Weeks 1–4): single-node PostgreSQL.             │
│  Deliberate. Master the single-node before adding distribution.          │
│  Phase 2+ (Weeks 5+): introduce distribution only where needed.         │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### Lab (30 min) — Docker Environment Setup

#### Infrastructure Topology

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Week 1 Lab Stack — MSI Alpha 17 CV · 64 GB RAM · Win 11 + WSL2         │
│                                                                          │
│  ┌─────────────────────────────────────────────────────────────────┐     │
│  │  Docker Compose (WSL2 · 48 GB allocated)                        │     │
│  │                                                                 │     │
│  │  ┌──────────────────┐  ┌────────────────┐  ┌────────────────┐  │     │
│  │  │  PostgreSQL 16   │  │   Prometheus   │  │    Grafana     │  │     │
│  │  │  :5432 · 6GB lim │  │   :9090 · 1GB  │  │   :3000 · 512M │  │     │
│  │  │  shared_buf: 2GB │  └───────┬────────┘  └────────────────┘  │     │
│  │  │  wal_level:logicl│          │ scrape                        │     │
│  │  └──────────────────┘  ┌───────▼────────┐                      │     │
│  │                         │ pg_exporter   │                      │     │
│  │  ┌──────────────────┐  │   :9187 · 128M │                      │     │
│  │  │  SQL Server 2022 │  └────────────────┘                      │     │
│  │  │  Developer Ed.   │                                           │     │
│  │  │  :1433 · 4GB lim │  ← Friday lab only                      │     │
│  │  └──────────────────┘                                           │     │
│  │                                                                 │     │
│  │  Total Week 1 stack: ~12 GB / 48 GB WSL2                        │     │
│  └─────────────────────────────────────────────────────────────────┘     │
│                                                                          │
│  Client tools (on Win 11 host):                                          │
│  ├── Azure Data Studio     → connects to both PG (:5432) and SQLSV(:1433)│
│  ├── pgAdmin 4             → PostgreSQL query browser + EXPLAIN viewer   │
│  └── Grafana :3000         → SLO dashboards, buffer hit ratio            │
└──────────────────────────────────────────────────────────────────────────┘
```

#### Step 1: WSL2 Memory Config

```powershell
# PowerShell (Admin) — only needed once
$wslConfig = @"
[wsl2]
memory=48GB
processors=8
swap=8GB

[experimental]
autoMemoryReclaim=gradual
sparseVhd=true
"@
$wslConfig | Out-File "$env:USERPROFILE\.wslconfig" -Encoding UTF8

wsl --shutdown
Start-Sleep -Seconds 8
wsl

# Verify inside WSL2:
# free -h   → should show ~48G total
```

#### Step 2: Docker Desktop Settings

```
Docker Desktop → Settings → Resources → Advanced:
  CPUs: 8
  Memory: 48 GB   ← CRITICAL
  Swap: 4 GB
  Disk: 200 GB

General:
  ✅ Use WSL 2 based engine
```

#### Step 3: Directory Structure

```powershell
New-Item -ItemType Directory -Path C:\ddia-study\week1\docker
New-Item -ItemType Directory -Path C:\ddia-study\week1\docker\init-scripts
New-Item -ItemType Directory -Path C:\ddia-study\week1\docker\prometheus
New-Item -ItemType Directory -Path C:\ddia-study\week1\results
New-Item -ItemType Directory -Path C:\ddia-study\week1\scripts
```

#### Step 4: Docker Compose — Week 1 Stack

**`C:\ddia-study\week1\docker\docker-compose.yml`:**

```yaml
version: '3.9'

networks:
  ddia-net:
    driver: bridge

volumes:
  pg_data:
  sqlsv_data:
  prometheus_data:
  grafana_data:

services:

  # ── PostgreSQL 16 ─────────────────────────────────────────────────────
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
        -c random_page_cost=1.1
        -c log_min_duration_statement=100
        -c log_checkpoints=on
        -c log_lock_waits=on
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
          memory: 6G
        reservations:
          memory: 3G
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ddia -d labdb"]
      interval: 10s
      timeout: 5s
      retries: 5

  # ── SQL Server 2022 Developer Edition ─────────────────────────────────
  # Runs on Linux (Ubuntu 22.04) inside Docker — full Developer features
  # Dedicated for Friday lab sessions only — can stop Mon-Thu to save RAM
  sqlserver:
    image: mcr.microsoft.com/mssql/server:2022-latest
    container_name: sqlserver-dev
    restart: unless-stopped
    networks: [ddia-net]
    environment:
      ACCEPT_EULA: "Y"
      MSSQL_PID: Developer          # Free Developer Edition — full features
      MSSQL_SA_PASSWORD: "Ddia@Lab2025!"
      MSSQL_MEMORY_LIMIT_MB: "4096" # Cap at 4GB — leaves room for PostgreSQL
      MSSQL_AGENT_ENABLED: "false"  # Disable SQL Agent (saves ~200MB)
    volumes:
      - sqlsv_data:/var/opt/mssql
    ports:
      - "1433:1433"
    deploy:
      resources:
        limits:
          memory: 4G
        reservations:
          memory: 2G
    healthcheck:
      test: ["CMD-SHELL",
             "/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Ddia@Lab2025!' -Q 'SELECT 1' -No -C"]
      interval: 15s
      timeout: 10s
      retries: 8
      start_period: 30s

  # ── Prometheus ────────────────────────────────────────────────────────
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
    ports:
      - "9090:9090"
    deploy:
      resources:
        limits:
          memory: 1G

  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    restart: unless-stopped
    networks: [ddia-net]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
    volumes:
      - grafana_data:/var/lib/grafana
    ports:
      - "3000:3000"
    deploy:
      resources:
        limits:
          memory: 512M
    depends_on: [prometheus]
```

**`week1/docker/init-scripts/01-setup.sql`:**

```sql
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE EXTENSION IF NOT EXISTS pageinspect;
CREATE EXTENSION IF NOT EXISTS pgstattuple;
CREATE EXTENSION IF NOT EXISTS pg_buffercache;

CREATE SCHEMA IF NOT EXISTS lab;

-- Verify startup config
SELECT name, setting, unit
FROM pg_settings
WHERE name IN (
    'shared_buffers','wal_level','synchronous_commit',
    'track_io_timing','work_mem'
)
ORDER BY name;
```

**`week1/docker/prometheus/prometheus.yml`:**

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'postgres'
    static_configs:
      - targets: ['pg-exporter:9187']
```

#### Step 5: Start the Stack

```powershell
cd C:\ddia-study\week1\docker

# Start PostgreSQL + monitoring (SQL Server starts Friday)
docker compose up postgres pg-exporter prometheus grafana -d

# Verify PostgreSQL healthy
docker compose ps
docker exec -it pg-primary psql -U ddia -d labdb -c "\dx"

# Open Grafana: http://localhost:3000 (admin/admin)
# Import dashboard ID 9628 (PostgreSQL Exporter)
```

> **Monday result to save:** Docker stack healthy, extensions loaded, Grafana showing PostgreSQL metrics.

---

## 3. Tuesday

### Theory (30 min) — DDIA Ch.2: Non-Functional Requirements

#### 3.1 Social Network Case Study — Fan-Out Problem

This is new in the 2nd edition (Ch.2 p.34). Kleppmann uses it to make load parameters concrete before the abstract definitions.

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Social Network Timeline — Kleppmann's Fan-Out Problem                  │
│                                                                          │
│  Data: 500M posts/day = 5,800 posts/sec average                         │
│        Average user: 200 followers, 200 following                        │
│        Spike: 150,000 posts/sec                                          │
│                                                                          │
│  OPTION 1 — Pull on Read (query at request time):                       │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  SELECT posts.*, users.* FROM posts                               │  │
│  │  JOIN follows ON posts.sender_id = follows.followee_id            │  │
│  │  WHERE follows.follower_id = :user                                │  │
│  │  ORDER BY posts.timestamp DESC LIMIT 1000                         │  │
│  │                                                                   │  │
│  │  Cost: 10M online users × poll every 5s = 2M queries/sec         │  │
│  │        × 200 followees per user = 400M post lookups/sec           │  │
│  │  Result: IMPOSSIBLE at scale                             ❌        │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  OPTION 2 — Push on Write (materialise timeline per follower):           │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  On each post: fan-out to all N followers' inbox tables            │  │
│  │  Cost: 5,800 posts/sec × 200 followers = 1.16M writes/sec         │  │
│  │  Read: simply read pre-built timeline from cache                  │  │
│  │  Result: manageable, fast reads                          ✅        │  │
│  │                                                                   │  │
│  │  Exception — Celebrity Problem:                                   │  │
│  │  Obama (100M followers) × 1 post = 100M timeline writes           │  │
│  │  Fix: store celebrity posts separately, merge at read time        │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  → This is exactly Capstone 2's challenge:                              │
│    Driver location updates (push) vs ride-request matching (hybrid)     │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 3.2 Percentile SLOs — The Right Metric

```
┌──────────────────────────────────────────────────────────────────────────┐
│  DDIA Ch.2 p.40 — Why Percentiles Beat Averages                        │
│                                                                          │
│  Response time distribution for 100 requests:                           │
│                                                                          │
│  ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓░░░░░░░░░░░░░░░░░░░░░░░░░░░  ← most requests fast  │
│  0ms                            500ms        2000ms                     │
│                                                                          │
│  mean    = misleading (pulled up by outliers)                           │
│  p50     = 50th percentile = median → "typical user experience"         │
│  p95     = 95 in 100 faster than this                                   │
│  p99     = 99 in 100 faster → Amazon measures internal services here    │
│  p999    = 99.9th → 1 in 1,000 slow (diminishing returns to optimise)   │
│                                                                          │
│  Tail Latency Amplification (DDIA Ch.2 p.41):                          │
│  If request calls 5 services, each with 1% chance of slow response:    │
│  P(at least one slow) = 1 − 0.99^5 ≈ 4.9%                             │
│  → Your multi-service calls cascade p99 dramatically                   │
│                                                                          │
│  Your SLO targets (this programme):                                     │
│  p50 < 10ms  (typical OLTP read from buffer pool)                       │
│  p99 < 50ms  (SLA boundary — triggers alert if breached)               │
│  p999 < 100ms (long-tail bound — investigate if consistently hit)       │
│                                                                          │
│  Metastable Failure (NEW in 2nd ed, Ch.2 p.38):                        │
│  System overloads → clients retry → MORE load → stuck overloaded        │
│  Never recovers until restart — production incident pattern             │
│  Fix: exponential backoff + jitter + circuit breaker (Resilience4j)    │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 3.3 Scalability Architectures (New in Ch.2, p.51)

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Three Scalability Architectures — DDIA Ch.2                            │
│                                                                          │
│  SHARED-MEMORY (vertical scale):                                         │
│  ┌──────────────────────────────┐                                        │
│  │  One big machine             │                                        │
│  │  All CPUs share same RAM     │ → NUMA (Non-Uniform Memory Access)    │
│  │  All CPUs share same disk    │    latency when crossing socket        │
│  │  Ceiling: largest machine    │                                        │
│  │  Your PostgreSQL Docker = this model inside the container            │
│  └──────────────────────────────┘                                        │
│                                                                          │
│  SHARED-DISK (compute separated, storage shared):                        │
│  ┌────────────────┐  ┌────────────────┐                                  │
│  │  Compute Node 1│  │  Compute Node 2│                                  │
│  └───────┬────────┘  └───────┬────────┘                                  │
│          └──────────┬─────────┘                                          │
│               ┌─────▼──────┐                                             │
│               │  Shared SAN│  → Oracle RAC, AWS Aurora, Azure Hyperscale│
│               └────────────┘    Risk: storage bottleneck                 │
│                                                                          │
│  SHARED-NOTHING (horizontal scale):                                      │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                               │
│  │  Node 1  │  │  Node 2  │  │  Node 3  │  Each has own CPU+RAM+disk   │
│  │ CPU+RAM  │  │ CPU+RAM  │  │ CPU+RAM  │  Network = only communication │
│  │ + Disk   │  │ + Disk   │  │ + Disk   │                               │
│  └──────────┘  └──────────┘  └──────────┘                               │
│  Examples: Kafka (5-broker cluster), Cassandra, CockroachDB             │
│  Benefit: scales to thousands of nodes                                  │
│  Cost: distributed systems complexity (Phases 2–3 of this study)        │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### Lab (30 min) — B-Tree Internals with pageinspect

```sql
-- Connect to PostgreSQL
docker exec -it pg-primary psql -U ddia -d labdb

-- ① Create representative OLTP table (System of Record)
CREATE TABLE lab.orders (
    order_id    BIGSERIAL PRIMARY KEY,
    customer_id INT NOT NULL,
    amount      NUMERIC(12,2) NOT NULL,
    status      VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ② Load 1M rows (simulating OLTP write pattern from Ch.1)
INSERT INTO lab.orders (customer_id, amount, status, created_at)
SELECT
    (random() * 100000)::INT,
    (random() * 10000)::NUMERIC(12,2),
    (ARRAY['PENDING','COMPLETED','FAILED'])[floor(random()*3+1)],
    now() - (random() * INTERVAL '365 days')
FROM generate_series(1, 1000000);

-- ③ B-Tree metadata — equivalent of reading the index header
SELECT * FROM bt_metap('lab.orders_pkey');
-- KEY OUTPUT:
--   root:      root page number (e.g., 3)
--   level:     tree depth (typically 2–3 for 1M rows)
--   numleafpages: N  ← count this

-- ④ Root page stats — what does the top of the tree look like?
SELECT
    type,          -- 'r' = root, 'i' = internal, 'l' = leaf
    live_items,    -- entries on this page
    avg_item_size, -- average bytes per entry
    free_size,     -- bytes available
    btpo_level     -- level in tree (0=leaf)
FROM bt_page_stats(
    'lab.orders_pkey',
    (SELECT root FROM bt_metap('lab.orders_pkey'))
);

-- ⑤ Validate branching factor theory from DDIA Ch.4
-- Theory: page size 8KB / ~20 bytes per entry ≈ 400 entries per internal page
SELECT
    btpo_level                   AS tree_level,
    count(*)                     AS pages_at_level,
    avg(live_items)::INT         AS avg_entries_per_page
FROM generate_series(1,
    (SELECT numpages FROM bt_metap('lab.orders_pkey'))
) AS n
CROSS JOIN LATERAL (
    SELECT btpo_level, live_items
    FROM bt_page_stats('lab.orders_pkey', n)
) s
GROUP BY btpo_level
ORDER BY btpo_level;

-- ⑥ Prove DDIA's key claim: index scan cost = tree height × 1 page I/O each
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM lab.orders WHERE order_id = 500000;
-- Look for: "Buffers: shared hit=N"
-- N should equal tree depth (3–4 levels)
-- This is why B-Trees give near-O(1) lookup regardless of table size
```

**Record in `week1/results/tuesday_btree.txt`:**
- Tree depth (level from bt_metap)
- Pages per level (leaf count vs internal count)
- Calculated branching factor (leaf_pages / internal_pages)
- Buffers hit on the point query (= tree depth)

---

## 4. Wednesday

### Theory (30 min) — DDIA Ch.4 Intro: Storage Engine Fundamentals

#### 4.1 B-Tree vs LSM-Tree — The Core Storage Engine Trade-Off

```
┌──────────────────────────────────────────────────────────────────────────┐
│      B-Tree (PostgreSQL default) vs LSM-Tree (RocksDB, ClickHouse)     │
│                                                                          │
│  B-TREE WRITE PATH:                                                      │
│  Write → WAL (sequential) → shared_buffers (in-memory page modify)      │
│        → Background checkpoint → heap + index files on disk             │
│  Read:  B-tree traversal (3–4 page reads → 3–4 I/Os worst case)        │
│                                                                          │
│  LSM-TREE WRITE PATH:                                                    │
│  Write → WAL → Memtable (in-memory sorted tree) → SSTable file          │
│        → Background compaction merges SSTables across levels            │
│  Read:  Check Memtable → Level 0 SSTables → Level 1 → ... (with        │
│         Bloom filters to skip levels)                                   │
│                                                                          │
│  TRADE-OFF SUMMARY:                                                      │
│  ┌─────────────────────┬──────────────────┬──────────────────────────┐   │
│  │  Property           │  B-Tree (PG)     │  LSM (RocksDB/ClickHse) │   │
│  ├─────────────────────┼──────────────────┼──────────────────────────┤   │
│  │  Write I/O pattern  │  Random          │  Sequential (faster!)    │   │
│  │  Read p99 latency   │  Predictable     │  Spikes during compact.  │   │
│  │  Write amplification│  2–5×            │  10–30× (compaction)     │   │
│  │  Space efficiency   │  ~60–80% used    │  ~50% (compaction gaps)  │   │
│  │  Transaction support│  Native (MVCC)   │  Requires extra layer    │   │
│  │  Best use case      │  OLTP, mixed R/W │  Write-heavy ingest      │   │
│  │  Your usage         │  Ledger, orders  │  Kafka state stores,     │   │
│  │                     │  (Phase 1)       │  ClickHouse (Phase 3+)   │   │
│  └─────────────────────┴──────────────────┴──────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 4.2 WAL — Why Every Database Needs It

```
┌──────────────────────────────────────────────────────────────────────────┐
│  The WAL Problem: B-Tree page splits are not atomic                     │
│                                                                          │
│  Page split = writes to 3 locations:                                    │
│  1. New right page (half the keys moved here)                           │
│  2. Original left page (remaining keys)                                 │
│  3. Parent page (new child pointer added)                               │
│                                                                          │
│  If crash happens after step 1 but before step 3:                       │
│  → New page exists with no parent pointer → index CORRUPT               │
│                                                                          │
│  WAL Solution:                                                           │
│  Before writing ANY page → write intent to WAL (sequential, durable)   │
│  On crash recovery → replay WAL from last checkpoint → reconstruct      │
│  Result: either ALL 3 writes applied, or NONE (atomicity)              │
│                                                                          │
│  WAL Write Path (DDIA Ch.4 / PostgreSQL reality):                       │
│                                                                          │
│  Client COMMIT                                                           │
│    │                                                                     │
│    ▼                                                                     │
│  WAL Buffer (64MB in-memory) ← records appended here first             │
│    │                                                                     │
│    ▼  flush to disk (synchronous_commit=on waits HERE)                  │
│  WAL Segment File (pg_wal/ · 16MB files · LSN assigned)                │
│    │                                                                     │
│    ├── ACK returned to client  ← client sees COMMIT complete            │
│    │                                                                     │
│  shared_buffers (dirty pages)                                           │
│    │                                                                     │
│    ▼  async (checkpointer, spread over 90% of checkpoint interval)      │
│  Heap + Index Files on disk  ← crash-safe because WAL can reconstruct  │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### Lab (30 min) — WAL Inspection with pg_waldump

```sql
-- Connect to PostgreSQL
docker exec -it pg-primary psql -U ddia -d labdb

-- ① Capture LSN before a transaction
SELECT pg_current_wal_lsn() AS before_lsn;
-- Save the output: e.g., 0/1F3A0000

-- ② Run a 2-statement transaction (OLTP write pattern)
BEGIN;
INSERT INTO lab.orders (customer_id, amount, status)
VALUES (42, 999.99, 'PENDING');
UPDATE lab.orders SET status = 'COMPLETED' WHERE order_id = 1;
COMMIT;

-- ③ Capture LSN after
SELECT pg_current_wal_lsn() AS after_lsn;

-- ④ Measure WAL volume for this transaction
SELECT pg_wal_lsn_diff(
    pg_current_wal_lsn(),
    'PASTE_BEFORE_LSN_HERE'
) AS wal_bytes_for_txn;
-- Expect: 500–2500 bytes for this 2-statement transaction

-- ⑤ Get segment filename
SELECT pg_walfile_name('PASTE_BEFORE_LSN_HERE') AS segment_file;
```

```bash
# ⑥ Decode WAL records — inside PostgreSQL container
docker exec -it pg-primary bash

pg_waldump \
  --path=/var/lib/postgresql/data/pg_wal \
  --start=PASTE_BEFORE_LSN \
  --end=PASTE_AFTER_LSN \
  /var/lib/postgresql/data/pg_wal/$(pg_waldump \
    --path=/var/lib/postgresql/data/pg_wal \
    --start=PASTE_BEFORE_LSN 2>&1 | head -1 | awk '{print $NF}' | tr -d ':') \
  2>/dev/null | head -30
```

**What you will see (record types for a 2-statement transaction):**

```
rmgr: Transaction  desc: BEGIN
rmgr: Heap         desc: INSERT off 1        ← INSERT row into heap
rmgr: Btree        desc: INSERT_LEAF off 42  ← index maintained for INSERT
rmgr: Heap         desc: UPDATE old_off 1 new_off 2  ← UPDATE creates new version
rmgr: Btree        desc: (no entry if HOT update)    ← index skip if HOT applies
rmgr: Transaction  desc: COMMIT              ← the commit record (durable point)
```

**The key insight from DDIA Ch.4:** You wrote 2 SQL statements but PostgreSQL wrote 5–6 WAL records. This is write amplification. Every insert also updates the B-Tree index (separate WAL records). Every update creates a new row version (MVCC) without deleting the old one.

```sql
-- ⑦ Test synchronous_commit trade-off (DDIA Ch.4 concept)
-- Baseline TPS with synchronous_commit=on
-- (quick 30-second test — full baseline on Thursday)
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 10 -j 2 -T 30 2>&1 | grep "tps ="

-- Change to off (risky — only for measurement)
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "ALTER SYSTEM SET synchronous_commit = off; SELECT pg_reload_conf();"

docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 10 -j 2 -T 30 2>&1 | grep "tps ="

-- IMMEDIATELY restore to on
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "ALTER SYSTEM SET synchronous_commit = on; SELECT pg_reload_conf();"

-- Record: TPS difference and data loss window (wal_writer_delay = 200ms)
```

---

## 5. Thursday

### Full Lab (60 min) — pgbench Baseline + Buffer Pool

#### Part A: Initialize and Run 5K TPS Baseline (25 min)

```bash
# ① Initialize pgbench dataset (scale=100 → ~1.5GB)
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -i -s 100 --foreign-keys --quiet

# ② Run standard TPC-B workload
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 50 -j 4 -T 120 -r \
  2>&1 | tee /tmp/week1_baseline.txt

docker cp pg-primary:/tmp/week1_baseline.txt \
  C:\ddia-study\week1\results\baseline_5k_tps.txt
```

**Results template (`week1/results/baseline_5k_tps.txt`):**

```
═══════════════════════════════════════════════════════
  Week 1 pgbench Baseline
  Date: [date]  Machine: MSI Alpha 17 CV 64GB
  shared_buffers=2GB  synchronous_commit=on
  Clients=50  Threads=4  Duration=120s
═══════════════════════════════════════════════════════
TPS (including connections):  ___
TPS (excluding connections):  ___
Latency average:              ___ ms
Latency stddev:               ___ ms

Per-statement:
  BEGIN:     ___ ms
  UPDATE:    ___ ms
  SELECT:    ___ ms
  INSERT:    ___ ms
  COMMIT:    ___ ms

Target: 5,000 TPS — ACHIEVED: YES / NO
═══════════════════════════════════════════════════════
```

#### Part B: Buffer Pool Observation (20 min)

```sql
-- Open second terminal while pgbench runs (or after)
docker exec -it pg-primary psql -U ddia -d labdb

-- ① Reset statistics
SELECT pg_stat_reset();

-- ② Cold read (first access — pages fetched from disk)
SELECT count(*) FROM lab.orders WHERE amount > 5000;

-- ③ Measure cold hit ratio
SELECT
    relname,
    heap_blks_read                           AS disk_reads,
    heap_blks_hit                            AS cache_hits,
    round(heap_blks_hit::numeric /
        nullif(heap_blks_hit + heap_blks_read, 0) * 100, 2) AS hit_ratio_pct
FROM pg_statio_user_tables
WHERE relname = 'orders';
-- Expected: 20–60% on cold read

-- ④ Warm read (same query — now in shared_buffers)
SELECT count(*) FROM lab.orders WHERE amount > 5000;

-- ⑤ Measure warm hit ratio
SELECT
    relname,
    heap_blks_read  AS disk_reads,
    heap_blks_hit   AS cache_hits,
    round(heap_blks_hit::numeric /
        nullif(heap_blks_hit + heap_blks_read, 0) * 100, 2) AS hit_ratio_pct
FROM pg_statio_user_tables
WHERE relname = 'orders';
-- Expected: ~99–100% (all pages now in shared_buffers)

-- ⑥ What's in shared_buffers right now?
SELECT
    c.relname,
    count(*)                        AS cached_pages,
    pg_size_pretty(count(*) * 8192) AS cached_size,
    round(avg(b.usagecount), 1)     AS avg_usage_count  -- clock-sweep relevance
FROM pg_buffercache b
JOIN pg_class c ON b.relfilenode = c.relfilenode
WHERE b.relfilenode IS NOT NULL
GROUP BY c.relname
ORDER BY cached_pages DESC
LIMIT 10;
-- High usagecount = hot pages (survive clock-sweep eviction longer)

-- ⑦ EXPLAIN BUFFERS habit — run this daily
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM lab.orders
WHERE customer_id = 42
  AND created_at >= now() - INTERVAL '30 days';
-- Read: Buffers: shared hit=N read=M
-- hit=N → served from shared_buffers (fast)
-- read=M → fetched from disk (target: 0 for hot tables)
```

#### Part C: Connect to DDIA Theory (15 min — written reflection)

Write in `week1/results/theory_connections.md`:

```markdown
## DDIA Ch.1–2 → Lab Connections

1. OLTP pattern confirmed:
   pgbench runs point queries and individual row updates — matches
   DDIA Table 1-1 "fixed, predefined queries" pattern.
   Our orders table = System of Record (OLTP).

2. Fan-out observed:
   Each pgbench UPDATE touches: the row (heap write) + the index (B-tree write)
   + WAL record for each. This is write fan-out at the storage layer.

3. Percentile SLOs from pgbench output:
   - Average latency: ___ ms
   - Stddev: ___ ms (high stddev = tail latency issue)
   - p99 requires k6 measurement (next week)

4. Buffer hit ratio = OLTP health signal:
   Cold: ___% → Warm: ___% (target > 99% in production)
   Low hit ratio → shared_buffers too small → pages fetched from disk →
   slow reads → bad p99 latency (DDIA Ch.2 tail latency amplification).

5. synchronous_commit off gave ___% TPS improvement.
   Risk: 200ms data loss window (wal_writer_delay).
   For System of Record (ledger): NEVER use off.
   For derived data pipeline writes (analytics): acceptable.
```

---

## 6. Friday

### Full Lab (60 min) — SQL Server 2022 Developer in Docker

#### 6.1 SQL Server Docker — Setup (15 min)

SQL Server 2022 runs on Linux (Ubuntu 22.04) inside Docker. It has **full Enterprise-equivalent features** in Developer Edition — every DMV, DBCC command, and internal tool you need for this study is available.

```powershell
# Start SQL Server container (already in docker-compose.yml)
cd C:\ddia-study\week1\docker
docker compose up sqlserver -d

# Watch startup (SQL Server takes 20–30 seconds to initialise)
docker logs sqlserver-dev -f
# Wait for: "SQL Server is now ready for client connections."

# Verify it's running
docker exec -it sqlserver-dev \
  /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P "Ddia@Lab2025!" \
  -Q "SELECT @@VERSION" -No -C
# Expected: Microsoft SQL Server 2022 ...
```

**Connect from Azure Data Studio (install from https://aka.ms/azuredatastudio):**

```
Server:   localhost,1433
Auth:     SQL Login
Username: sa
Password: Ddia@Lab2025!
Encrypt:  Optional (for lab use)
```

#### 6.2 Create Lab Database (5 min)

```sql
-- Run in Azure Data Studio or sqlcmd
CREATE DATABASE ddia_lab;
GO
USE ddia_lab;
GO

-- Same semantic as PostgreSQL lab — OLTP System of Record table
CREATE TABLE dbo.orders (
    order_id    BIGINT IDENTITY(1,1) PRIMARY KEY,
    customer_id INT NOT NULL,
    amount      DECIMAL(12,2) NOT NULL,
    status      VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at  DATETIME2 NOT NULL DEFAULT SYSDATETIME()
);
GO

-- Load 1M rows (SQL Server equivalent of generate_series)
-- Uses cross-join of system tables to generate many rows fast
INSERT INTO dbo.orders (customer_id, amount, status, created_at)
SELECT TOP 1000000
    ABS(CHECKSUM(NEWID())) % 100000 + 1,
    CAST(ABS(CHECKSUM(NEWID())) % 10000 + 1 AS DECIMAL(12,2)),
    CHOOSE(ABS(CHECKSUM(NEWID())) % 3 + 1,
           'PENDING','COMPLETED','FAILED'),
    DATEADD(DAY, -(ABS(CHECKSUM(NEWID())) % 365), SYSDATETIME())
FROM sys.all_objects a
CROSS JOIN sys.all_objects b;
GO

-- Verify
SELECT count(*) AS row_count FROM dbo.orders;
-- Expected: 1,000,000
```

#### 6.3 B-Tree Internals — DBCC IND + sys.dm_db_index_physical_stats (15 min)

```sql
-- ① Index structure map — equivalent of bt_metap() in PostgreSQL
-- Lists every page in the index with its level and type
DBCC IND('ddia_lab', 'dbo.orders', 1);
GO
-- Key columns:
--   IndexLevel: 0=leaf, 1=intermediate, 2=root (matches PostgreSQL btpo_level)
--   PageType:   1=data/leaf page, 2=index/internal page, 10=IAM page
--   IndexID:    1 = clustered index (= the table itself in SQL Server)
-- Count pages at each level — this IS the B-Tree structure map

-- ② Pages per level with statistics — equivalent of bt_page_stats aggregate
-- This is the SQL Server equivalent of the branching factor query from Tuesday
SELECT
    index_depth         AS tree_height,
    index_level         AS level_number,    -- 0=leaf, max=root
    page_count          AS pages_at_level,
    record_count        AS records_at_level,
    avg_record_size_in_bytes AS avg_entry_bytes,
    -- Calculated branching factor: 8192 / avg_entry_bytes
    CAST(8192.0 / avg_record_size_in_bytes AS INT) AS theoretical_branching_factor
FROM sys.dm_db_index_physical_stats(
    DB_ID('ddia_lab'),
    OBJECT_ID('dbo.orders'),
    1,       -- index_id = 1 (clustered index)
    NULL,    -- all partitions
    'DETAILED'  -- CRITICAL: must be DETAILED for level-by-level breakdown
)
ORDER BY index_level;
GO
-- Compare with PostgreSQL:
-- PostgreSQL btpo_level 0 = SQL Server index_level 0 (both = leaf)
-- avg_item_size (PG) ≈ avg_record_size_in_bytes (SQLSV) — same concept

-- ③ Point query I/O — equivalent of EXPLAIN (BUFFERS) in PostgreSQL
SET STATISTICS IO ON;
SET STATISTICS TIME ON;
GO
SELECT * FROM dbo.orders WHERE order_id = 500000;
GO
SET STATISTICS IO OFF;
SET STATISTICS TIME OFF;
GO
-- Read the output:
-- "Table 'orders'. Scan count 0, logical reads N"
-- logical reads N = pages read from buffer pool (= DDIA's "4 I/Os per lookup")
-- physical reads 0 = all served from buffer pool (equivalent to PG "shared hit")
-- Compare N with tree depth from step ② — they should match!
```

#### 6.4 Transaction Log — fn_dblog (equivalent of pg_waldump) (10 min)

```sql
-- ④ Read transaction log records — fn_dblog = SQL Server's pg_waldump
-- Capture starting LSN
DECLARE @start_lsn NVARCHAR(25);
SELECT @start_lsn = MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL);
PRINT 'Start LSN: ' + @start_lsn;
GO

-- Run a 2-statement transaction (same as PostgreSQL Wednesday lab)
BEGIN TRAN;
    INSERT INTO dbo.orders (customer_id, amount, status)
    VALUES (42, 999.99, 'PENDING');
    UPDATE dbo.orders SET status = 'COMPLETED' WHERE order_id = 1;
COMMIT;
GO

-- Read the log records generated (equivalent of pg_waldump output)
SELECT
    [Current LSN]       AS lsn,          -- Log Sequence Number
    Operation           AS op_type,      -- what happened
    Context             AS context,      -- where (heap, index leaf, etc.)
    [Transaction ID],
    [Log Record Length] AS bytes         -- bytes per record
FROM sys.fn_dblog(NULL, NULL)
WHERE [Transaction ID] = (
    -- Get the most recent transaction ID
    SELECT TOP 1 [Transaction ID]
    FROM sys.fn_dblog(NULL, NULL)
    WHERE Operation = 'LOP_COMMIT_TRAN'
    ORDER BY [Current LSN] DESC
)
ORDER BY [Current LSN];
GO
```

**What you will see (compare with pg_waldump from Wednesday):**

```
PostgreSQL WAL record        SQL Server fn_dblog equivalent
─────────────────────────    ──────────────────────────────
BEGIN                        LOP_BEGIN_XACT
Heap: INSERT                 LOP_INSERT_ROWS  (LCX_HEAP)
Btree: INSERT_LEAF           LOP_INSERT_ROWS  (LCX_INDEX_LEAF)
Heap: UPDATE                 LOP_MODIFY_ROW   (LCX_HEAP)
Transaction: COMMIT          LOP_COMMIT_TRAN
```

Same pattern, different names. Both databases write WAL-style logs to guarantee crash recovery.

#### 6.5 Buffer Pool + Hit Ratio (10 min)

```sql
-- ⑤ Buffer pool contents — equivalent of pg_buffercache
SELECT
    o.name                          AS table_name,
    COUNT(*)                        AS cached_pages,
    COUNT(*) * 8 / 1024             AS cached_mb,
    SUM(CAST(b.is_modified AS INT)) AS dirty_pages   -- dirty = not flushed to disk
FROM sys.dm_os_buffer_descriptors b
JOIN sys.allocation_units au
    ON b.allocation_unit_id = au.allocation_unit_id
JOIN sys.partitions p
    ON au.container_id =
       CASE WHEN au.type IN (1,3)
            THEN p.hobt_id
            ELSE p.partition_id END
JOIN sys.objects o ON p.object_id = o.object_id
WHERE b.database_id = DB_ID('ddia_lab')
  AND o.is_ms_shipped = 0
GROUP BY o.name
ORDER BY cached_pages DESC;
GO

-- ⑥ Buffer hit ratio — equivalent of pg_statio_user_tables hit ratio
SELECT
    counter_name,
    cntr_value
FROM sys.dm_os_performance_counters
WHERE object_name LIKE '%Buffer Manager%'
  AND counter_name IN (
    'Buffer cache hit ratio',        -- target: > 99
    'Buffer cache hit ratio base',   -- denominator for the ratio
    'Page reads/sec',                -- disk I/Os (want this low)
    'Checkpoint pages/sec',          -- flush rate
    'Lazy writes/sec'                -- eviction rate (want this low)
  );
GO
-- Buffer cache hit ratio > 99% = equivalent to PG buffer hit ratio > 99%
-- Same target, same interpretation, different DMV name

-- ⑦ Delayed Durability — equivalent of synchronous_commit=off
-- Measure 1000 individual commits with synchronous durability (default)
DECLARE @start DATETIME2 = SYSDATETIME();
DECLARE @i INT = 0;
WHILE @i < 1000 BEGIN
    INSERT INTO dbo.orders (customer_id, amount, status) VALUES (1, 100.00, 'PENDING');
    SET @i = @i + 1;
END
SELECT
    DATEDIFF(MILLISECOND, @start, SYSDATETIME()) AS sync_ms_for_1000_commits;
GO

-- Switch to delayed durability (= synchronous_commit=off in PostgreSQL)
-- Risk: up to ~wal_writer_delay (SQL Server default: 200ms) data loss
ALTER DATABASE ddia_lab SET DELAYED_DURABILITY = FORCED;
GO

DECLARE @start DATETIME2 = SYSDATETIME();
DECLARE @i INT = 0;
WHILE @i < 1000 BEGIN
    INSERT INTO dbo.orders (customer_id, amount, status) VALUES (1, 100.00, 'PENDING');
    SET @i = @i + 1;
END
SELECT
    DATEDIFF(MILLISECOND, @start, SYSDATETIME()) AS async_ms_for_1000_commits;
GO

-- RESTORE TO SAFE DEFAULT IMMEDIATELY
ALTER DATABASE ddia_lab SET DELAYED_DURABILITY = DISABLED;
GO

-- Record: sync_ms / async_ms ratio → this is the TPS improvement from async commits
-- Same trade-off as PostgreSQL: faster but up to 200ms data loss window
```

#### 6.6 fillfactor — Identical in SQL Server (5 min)

```sql
-- ⑧ fillfactor in SQL Server — SAME syntax as PostgreSQL
-- Update-heavy table: leave 30% free space to prevent page splits
CREATE INDEX idx_orders_customer
ON dbo.orders (customer_id)
WITH (FILLFACTOR = 70);   -- identical to PostgreSQL WITH (fillfactor = 70)
GO

-- Verify
SELECT name, fill_factor
FROM sys.indexes
WHERE object_id = OBJECT_ID('dbo.orders')
  AND name = 'idx_orders_customer';
GO
-- fill_factor = 70 confirmed

-- The concept is IDENTICAL:
-- fillfactor=70: append-only/insert-only tables → fillfactor=100 (no wasted space)
-- fillfactor=70: update-heavy tables (orders.status changes) → avoid splits
```

---

## 7. PostgreSQL vs SQL Server Comparison

```
┌──────────────────────────────────────────────────────────────────────────┐
│  Week 1 — Complete Concept Mapping                                       │
├────────────────────────────┬───────────────────┬────────────────────────┤
│  Concept                   │  PostgreSQL        │  SQL Server 2022       │
├────────────────────────────┼───────────────────┼────────────────────────┤
│  Page size                 │  8 KB (default)    │  8 KB (default) SAME  │
│  B-Tree inspection         │  bt_metap()        │  DBCC IND              │
│  B-Tree page stats         │  bt_page_stats()   │  dm_db_index_          │
│                            │                    │  physical_stats DETAIL │
│  WAL/Log decode            │  pg_waldump CLI    │  sys.fn_dblog()        │
│  WAL record: row insert    │  rmgr: Heap INSERT │  LOP_INSERT_ROWS       │
│                            │                    │  LCX_HEAP              │
│  WAL record: index update  │  rmgr: Btree       │  LOP_INSERT_ROWS       │
│                            │  INSERT_LEAF       │  LCX_INDEX_LEAF        │
│  WAL record: commit        │  rmgr: Transaction │  LOP_COMMIT_TRAN       │
│                            │  COMMIT            │                        │
│  LSN concept               │  pg_current_wal_lsn│  [Current LSN] column  │
│                            │  (64-bit byte pos) │  in fn_dblog           │
│  Buffer pool view          │  pg_buffercache    │  dm_os_buffer_         │
│                            │                    │  descriptors           │
│  Buffer hit ratio          │  pg_statio_user_tb │  dm_os_performance_    │
│                            │  heap_blks_hit /   │  counters:             │
│                            │  (hit + read)      │  Buffer cache hit ratio│
│  Async commit (risky)      │  synchronous_commit│  DELAYED_DURABILITY    │
│                            │  = off             │  = FORCED              │
│  fillfactor syntax         │  WITH (fillfactor) │  WITH (FILLFACTOR)     │
│                            │                    │  ← IDENTICAL SYNTAX!   │
│  Page eviction algorithm   │  Clock-sweep       │  LRU-K2 (different     │
│                            │                    │  algorithm, same goal) │
│  EXPLAIN BUFFERS           │  EXPLAIN (BUFFERS) │  SET STATISTICS IO ON  │
│  Benchmark tool            │  pgbench           │  HammerDB (free)       │
├────────────────────────────┼───────────────────┼────────────────────────┤
│  Week 1 SQL Server coverage│                    │  ~95% covered          │
│  Gaps                      │  pageinspect richer│  DBCC PAGE gives same  │
│                            │  (direct slot view)│  data, different format│
└────────────────────────────┴───────────────────┴────────────────────────┘

KEY ARCHITECTURAL DIFFERENCE (important for Week 2+):
PostgreSQL: MVCC via row versions (xmin/xmax stored in heap)
SQL Server: MVCC via row versioning in tempdb (RCSI — Read Committed
            Snapshot Isolation) or via locking (default isolation)
This difference matters for dead-tuple accumulation (VACUUM in PG vs
Ghost Records in SQL Server) — covered in Week 2.
```

---

## 8. Evidence to Collect

Save all of these in `C:\ddia-study\week1\results\`:

| File | Source | What It Proves |
|---|---|---|
| `btree_structure_pg.txt` | bt_metap + pages-per-level query | B-Tree depth validates DDIA theory |
| `btree_structure_sqlsv.txt` | dm_db_index_physical_stats DETAILED | SQL Server same depth, same branching factor |
| `wal_sample_pg.txt` | pg_waldump output | 5–6 WAL records per 2-statement txn |
| `wal_sample_sqlsv.txt` | fn_dblog output | Same pattern: BEGIN/INSERT/UPDATE/COMMIT |
| `wal_volume_pg.txt` | pg_wal_lsn_diff result | WAL bytes per transaction |
| `sync_vs_async_pg.txt` | pgbench TPS comparison | synchronous_commit=off TPS gain |
| `sync_vs_async_sqlsv.txt` | DELAYED_DURABILITY timing | Same concept, same trade-off |
| `buffer_cold_warm_pg.txt` | pg_statio_user_tables | Cold→Warm hit ratio progression |
| `buffer_pool_sqlsv.txt` | dm_os_performance_counters | SQL Server buffer hit ratio |
| `baseline_5k_tps.txt` | pgbench 120s run | 5K TPS baseline (compare in Week 4) |
| `theory_connections.md` | Your written reflection | DDIA Ch.1+2 → lab observations linked |

---

## 9. Key Tradeoffs to Internalize

**OLTP vs OLAP is a design decision, not a property of your database.** PostgreSQL can run OLAP queries (full table scans, aggregations). ClickHouse can run OLTP-style point queries. The distinction is which workload the system is *optimised* for. Design your schema and indexes for one dominant workload.

**synchronous_commit=on / DELAYED_DURABILITY=DISABLED is mandatory for a System of Record.** The throughput gain from async commits is real (you measured it). The data loss window (200ms) is real. For a financial ledger, losing 200ms of committed transactions is catastrophic. For a derived analytics pipeline writing to ClickHouse, 200ms loss is acceptable — you can replay from Kafka.

**B-Tree branching factor makes index height nearly irrelevant.** A 1B-row table still has a 5-level B-Tree (depth = ceil(log_400(1B)) ≈ 5). 5 page reads = 5 × ~0.1ms on NVMe = 0.5ms worst case for a cold lookup. Once pages are cached in shared_buffers/buffer pool, it's ~0.01ms. This is why OLTP can serve p99 < 50ms at 20K TPS.

**fillfactor is a write-pattern decision, not a random tuning knob.** For append-only tables (ledger_entries, sensor_events): fillfactor=100. For frequently updated tables (accounts.balance, orders.status): fillfactor=70. Wrong fillfactor on an update-heavy table causes constant page splits → B-Tree bloat → slower index scans over time. This is a design decision you make once and live with.

**Shared-nothing vs shared-memory is a scalability architecture choice.** Phase 1 PostgreSQL = shared-memory (one container, shared buffer pool). Phase 3 Kafka = shared-nothing (5 brokers, no shared state). The complexity you add in going shared-nothing is justified only when single-node capacity is genuinely exhausted. DDIA's point: don't rush to distribute.

---

## 10. Week 1 Self-Assessment

Answer without looking at notes:

1. Your PostgreSQL read replica has a 4-second replication lag. A user updates their profile on the primary, then immediately reads it from the replica and sees the old version. Classify this problem using DDIA Ch.1 terminology: is the replica a System of Record or derived data system? Why does the lag happen?

2. A B-Tree index on `BIGINT order_id` with 1 billion rows — how many levels deep is it? What is the maximum number of disk I/Os to find one row assuming NO data is in the buffer pool?

3. You run `ALTER SYSTEM SET synchronous_commit = off` on your financial ledger primary. The server crashes 100ms later. Which committed transactions might be lost, and why? What DDIA Ch.1 concept does this violate?

4. Your pgbench run shows: average latency = 5ms, stddev = 18ms. What does the high standard deviation tell you about tail latency? Why does DDIA Ch.2 say you should measure p99, not the average?

5. Explain why PostgreSQL generates more WAL records than SQL statements. For an INSERT into a table with one index: how many WAL record types are written?

6. Your buffer hit ratio is 87% under pgbench load. What does this mean? What do you check first? What is the root cause if `heap_blks_read` is high?

7. Classify your company's SQL Server as: OLTP or OLAP? System of Record or derived? Shared-memory, shared-disk, or shared-nothing? Justify each answer.

---

## 11. Further Reading & External References

### DDIA 2nd Edition — Sections to Revisit

| Pages | Topic | Priority |
|---|---|---|
| Ch.1 pp.3–11 | OLTP vs OLAP, Data Warehouse, Data Lake | High |
| Ch.1 pp.10–11 | Systems of Record and Derived Data | High |
| Ch.1 pp.14–17 | Cloud Native + storage/compute separation | Medium |
| Ch.1 pp.19–22 | Distributed vs Single-Node, Microservices | High |
| Ch.2 pp.34–36 | Social Network Case Study — Fan-Out | High |
| Ch.2 pp.37–43 | Percentiles, Tail Latency, Metastable Failure | High |
| Ch.2 pp.49–52 | Scalability architectures (shared-nothing) | Medium |
| Ch.4 pp.115–133 | B-Trees, LSM-Trees, WAL fundamentals | Critical |

### PostgreSQL Documentation

- [pageinspect Extension](https://www.postgresql.org/docs/16/pageinspect.html) — bt_metap, bt_page_stats, bt_page_items reference
- [WAL Internals](https://www.postgresql.org/docs/16/wal-internals.html) — LSN, checkpoint, WAL writer
- [pg_buffercache](https://www.postgresql.org/docs/16/pgbuffercache.html) — Inspect shared_buffers contents live
- [pg_stat_statements](https://www.postgresql.org/docs/16/pgstatstatements.html) — Top queries by total_time

### SQL Server Documentation

- [sys.dm_db_index_physical_stats](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-db-index-physical-stats-transact-sql) — B-Tree level breakdown (use DETAILED mode)
- [sys.fn_dblog](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-dblog-transact-sql) — Transaction log reader (pg_waldump equivalent)
- [sys.dm_os_buffer_descriptors](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-os-buffer-descriptors-transact-sql) — Buffer pool inspection
- [DBCC IND](https://www.sqlskills.com/blogs/paul/inside-the-storage-engine-using-dbcc-ind-to-find-out-if-page-splits-ever-caused-non-contiguous-extents/) — Paul Randal's guide to DBCC IND for B-Tree inspection
- [Delayed Durability](https://learn.microsoft.com/en-us/sql/relational-databases/logs/control-transaction-durability) — synchronous_commit=off equivalent

### Deep-Dive Resources

- **"The Internals of PostgreSQL"** — Hironobu Suzuki (interdb.jp) — Free online book; Chapter 1 (heap files) and Chapter 9 (WAL) map directly to Week 1 labs
- **"Inside the Storage Engine"** — Paul Randal (sqlskills.com) — 10-part series on SQL Server B-Tree and page internals; directly complements the fn_dblog and DBCC IND labs
- **CMU 15-445 Lecture 7: Tree Indexes** — Andy Pavlo (YouTube) — B+ Tree animation with branching factor math
- **COST Paper** (McSherry, Isard, Murray 2015) — "Scalability! But at What COST?" — The paper DDIA Ch.1 references for single-node vs distributed performance

### Tools

| Tool | Purpose | Install |
|---|---|---|
| Azure Data Studio | Free GUI for both PostgreSQL and SQL Server | https://aka.ms/azuredatastudio |
| pgAdmin 4 | PostgreSQL EXPLAIN visualiser | included in compose via pgadmin image |
| HammerDB | pgbench equivalent for SQL Server benchmarking | https://www.hammerdb.com |
| explain.depesz.com | Paste EXPLAIN output → annotated visual | web tool |

### Next Week Preview

Week 2 covers **DDIA Ch.3 Data Models** (new: GraphQL, Event Sourcing/CQRS) and **MVCC internals** — the xmin/xmax/ctid mechanism, dead tuple accumulation, HOT updates, and all index types beyond B-Tree (GIN for JSONB, BRIN for time-series, partial indexes). SQL Server equivalent: Row Versioning (RCSI), Ghost Records, and columnstore indexes. Target: 10K writes/sec.

---

> **Commit message for your study notes repo:**
> `feat(week1): DDIA 2nd ed Ch1+2+4 — OLTP/OLAP split, Fan-Out, percentile SLOs, B-Tree internals, WAL decode · PostgreSQL + SQL Server 2022 Docker parallel track`
