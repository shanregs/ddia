# Week 4 — Replication, Patroni HA & Sync Engines

> **Phase 1 | Dates: Jun 8–12 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.6 (Replication · Leader-Follower · Sync vs Async · Sync Engines · CRDTs · OT)**
> **Engines: PostgreSQL 16 + Patroni HA (Mon–Thu) · SQL Server 2022 Always On AG (Friday)**
> **Target: Patroni failover < 30s · 0 data loss · Phase 1 benchmark: 20K TPS + 80K QPS**

---

## C4 Architecture Diagrams

> 📄 **Colorful PDF:** `week4_c4_diagrams.pdf` — Patroni topology, replication lag, CRDT/OT theory, Always On AG.

---

### Diagram 1 — C4 Context: Week 4 Lab System *(Monday Setup)*

```
┌──────────────────────────────────────────────────────────────────────────┐
│  MSI Alpha 17 CV · 64 GB RAM · Windows 11 + WSL2 + Docker Desktop       │
│                                                                          │
│  [You] ─── Patroni REST API :8008 ─── patronictl CLI                   │
│       └─── HAProxy :5000 (writes) :5001 (reads) :7000 (stats)          │
│                                                                          │
│  ┌───────────────────────────── Docker Compose (WSL2 48 GB) ──────────┐  │
│  │                                                                    │  │
│  │  ┌────────────────────────────────────────────────────────────┐   │  │
│  │  │  etcd Cluster (Raft consensus — leader key management)     │   │  │
│  │  │  etcd-1 :2379  etcd-2 :2380  etcd-3 :2381                │   │  │
│  │  │  Quorum=2/3 · TTL=30s on leader lease                     │   │  │
│  │  └────────────────────────────────────────────────────────────┘   │  │
│  │                                                                    │  │
│  │  ┌──────────────┐  WAL  ┌──────────────┐  WAL  ┌──────────────┐  │  │
│  │  │  pg-primary  │──────▶│ pg-replica1  │──────▶│ pg-replica2  │  │  │
│  │  │  :5432 :8008 │       │  :5433 :8009 │       │  :5434 :8010 │  │  │
│  │  │  Patroni     │       │  SYNC replica│       │  ASYNC replica│  │  │
│  │  │  LEADER      │       │  0 data loss │       │  may lag     │  │  │
│  │  └──────────────┘       └──────────────┘       └──────────────┘  │  │
│  │                                                                    │  │
│  │  ┌─────────────────────────────────────────────────────────────┐  │  │
│  │  │  HAProxy :5000 → primary (writes)   :5001 → replicas (reads)│  │  │
│  │  └─────────────────────────────────────────────────────────────┘  │  │
│  │                                                                    │  │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐ │  │
│  │  │ pg-exporter  │  │  Prometheus  │  │  Grafana (replication    │ │  │
│  │  │   :9187      │  │    :9090     │  │   lag dashboard)  :3000  │ │  │
│  │  └──────────────┘  └──────────────┘  └──────────────────────────┘ │  │
│  │                                                                    │  │
│  │  ┌─────────────────────────────────────────────────────────────┐  │  │
│  │  │  SQL Server Always On AG  (:1433 :1434)  ← Friday only     │  │  │
│  │  └─────────────────────────────────────────────────────────────┘  │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  RAM: etcd×3 768MB + PG×3 18GB + HAProxy 256MB + Monitoring 2GB = 21GB  │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### Diagram 2 — Replication Lag: Sync vs Async *(Monday + Tuesday Theory)*

```
  DDIA Ch.6 — Leader-Follower Replication

  SYNCHRONOUS REPLICA (replica-1 in lab):
  ┌────────────────────────────────────────────────────────────────────┐
  │  Client COMMIT → Primary writes WAL → Replica-1 ACKs WAL          │
  │                                    → Client receives OK            │
  │                                                                    │
  │  Guarantee: Replica-1 has same data as primary ALWAYS             │
  │  Cost:      COMMIT waits for Replica-1 network round-trip          │
  │             If Replica-1 is down → PRIMARY BLOCKS (or degrades)   │
  │  Use for:   Capstone 1 financial ledger — 0 data loss mandatory   │
  └────────────────────────────────────────────────────────────────────┘

  ASYNCHRONOUS REPLICA (replica-2 in lab):
  ┌────────────────────────────────────────────────────────────────────┐
  │  Client COMMIT → Primary writes WAL → Client receives OK           │
  │                → Replica-2 receives WAL asynchronously             │
  │                                                                    │
  │  Guarantee: Replica-2 EVENTUALLY has same data (lag window)       │
  │  Benefit:   COMMIT not blocked by Replica-2 (fast writes)         │
  │  Risk:      If primary crashes, Replica-2 may lose N transactions  │
  │  Use for:   Read replicas for analytics, reporting queries        │
  └────────────────────────────────────────────────────────────────────┘

  Replication lag measurement:
  pg_stat_replication on primary:
    write_lag:  time for replica to write WAL to disk
    flush_lag:  time for replica to flush WAL (fsync)
    replay_lag: time for replica to apply changes to heap

  SELECT
      application_name,
      write_lag,          -- wall clock time for WAL write on replica
      flush_lag,          -- wall clock time for WAL flush on replica
      replay_lag,         -- wall clock time for heap replay on replica
      pg_wal_lsn_diff(sent_lsn, replay_lsn) AS bytes_behind
  FROM pg_stat_replication;

  Under pgbench load (target: replica-1 lag < 100ms):
  async replica-2 lag: typically 10–200ms (varies with write rate)
  sync  replica-1 lag: 0 (by definition — commit waits for it)

  SQL Server Always On equivalent:
  Synchronous-commit mode   = PostgreSQL synchronous_commit=on + sync replica
  Asynchronous-commit mode  = PostgreSQL asynchronous replica
  Readable secondary        = PostgreSQL hot standby (always readable in PG)
```

---

### Diagram 3 — Patroni Failover Sequence *(Tuesday Lab)*

```
  Patroni HA Cluster — Failover Timeline

  Normal state:
  ┌──────────────┐  etcd key: /patroni/leader = "pg-primary"
  │  pg-primary  │◄──── patronictl list shows: Leader
  │  (LEADER)    │
  └──────┬───────┘
         │ WAL streaming
  ┌──────▼───────┐  ┌──────────────┐
  │ pg-replica1  │  │ pg-replica2  │
  │ (SYNC)       │  │ (ASYNC)      │
  └──────────────┘  └──────────────┘

  ── Primary crashes at T=0 ─────────────────────────────────────────────

  T=0:    Primary container killed (docker stop pg-primary)
  T=10s:  etcd leader lease TTL expires (loop_wait=10s)
  T=11s:  Patroni candidates check: who has highest LSN?
  T=12s:  pg-replica1 (SYNC) wins — has same LSN as primary ✅
  T=13s:  pg-replica1 runs pg_promote() → becomes new primary
  T=14s:  etcd key updated: /patroni/leader = "pg-replica1"
  T=15s:  HAProxy health check: /primary endpoint
  T=16s:  HAProxy detects new primary → routes :5000 → pg-replica1
  T=18s:  Spring Boot: HikariCP detects disconnect → reconnects
  T=20s:  Application writes resume on pg-replica1 ✅

  Total failover: ~20 seconds  (target: < 30 seconds)
  Data loss: 0 (sync replica had same LSN) ✅

  Verify with LSN comparison:
  SELECT pg_current_wal_lsn() AS primary_lsn;  -- on new primary
  -- Should equal last committed LSN on old primary before crash

  ── pg-primary rejoins as replica ──────────────────────────────────────

  T=60s:  pg-primary container restarted
  T=65s:  Patroni on pg-primary: "I am not the leader" → start as replica
  T=70s:  pg-replica1 (new leader) streams WAL to pg-primary
  T=120s: pg-primary catches up — full cluster restored ✅

  patronictl switchover  ← manual planned failover (for upgrades)
  patronictl failover    ← manual forced failover (for testing)
```

---

### Diagram 4 — DDIA Ch.6 NEW: Sync Engines + Local-First Software *(Wednesday Theory)*

```
  DDIA Ch.6 pp.226–229 — CRDTs and Operational Transformation (NEW in 2nd Ed)

  Problem: Two users edit the same document while offline
  Both reconnect — how to merge without data loss?

  APPROACH 1: Last Write Wins (LWW)
  ┌────────────────────────────────────────────────────┐
  │  Alice edits at T=1: "Hello World"                 │
  │  Bob   edits at T=2: "Hi World"                    │
  │  LWW: Bob wins (later timestamp)                   │
  │  Result: Alice's edit LOST ❌                      │
  │  Used by: Redis, Cassandra (by default)            │
  └────────────────────────────────────────────────────┘

  APPROACH 2: CRDT (Conflict-Free Replicated Data Type)
  ┌────────────────────────────────────────────────────┐
  │  Each character gets unique immutable ID           │
  │  Alice inserts 'n' at pos 0: ID=3A, before i(1A) │
  │  Bob inserts '!' at pos 3:   ID=4B, after e(3A)  │
  │  Merge: IDs determine positions deterministically  │
  │  Result: "nice!" ✅ (NO transformation needed)    │
  │  Used by: Redis Enterprise, Riak, Yjs, Automerge  │
  │  Capstone 4 alternative: if true P2P needed       │
  └────────────────────────────────────────────────────┘

  APPROACH 3: Operational Transform (OT) — Capstone 4 choice
  ┌────────────────────────────────────────────────────┐
  │  Operations use integer positions + transformation │
  │  Alice: Insert('n', pos=0)                        │
  │  Bob:   Insert('!', pos=3)                        │
  │  Server sees Alice's op first → applies it        │
  │  Now text is "nice"                               │
  │  Bob's op arrives: pos=3 is now wrong!            │
  │  Transform: Bob's pos was BEFORE 'n' insertion?   │
  │    No → shift right → Insert('!', pos=4)         │
  │  Result: "nice!" ✅                               │
  │  Used by: Google Docs, Capstone 4 (Server-OT)    │
  └────────────────────────────────────────────────────┘

  CRDT vs OT for Capstone 4:
  ┌──────────────────────┬──────────────────┬──────────────────────┐
  │                      │  CRDT (Yjs)      │  Server-OT (chosen)  │
  ├──────────────────────┼──────────────────┼──────────────────────┤
  │  Server required?    │  No (true P2P)   │  Yes (Kafka = order) │
  │  Message size        │  Larger (IDs)    │  Smaller (integers)  │
  │  Implementation      │  Weeks (complex) │  Days (simpler)      │
  │  Google Docs style?  │  No              │  Yes                 │
  │  Convergence proof   │  Mathematical    │  Requires correctness│
  └──────────────────────┴──────────────────┴──────────────────────┘

  Local-First Software (DDIA Ch.6 p.227):
  App works fully offline → syncs when connected
  Requires: CRDT or OT for conflict resolution
  Examples: Linear (task mgmt), Figma (design), Notion
  Your Capstone 4: NOT fully local-first (requires server for ordering)
  Future evolution: add CRDT (Yjs) → true offline-first
```

---

### Diagram 5 — Phase 1 Benchmark: 20K TPS + 80K QPS Target *(Thursday)*

```
  Week 4 Phase 1 Benchmark Sprint — Full Stack

  ┌───────────────────────────────────────────────────────────────────┐
  │  Write path (20K TPS target):                                     │
  │                                                                   │
  │  k6 → HAProxy :5000 → Spring Boot :8080 → pg-primary :5432       │
  │        ↳ JDBC HikariCP pool=200                                   │
  │          ↳ INSERT ledger_entries (append-only, BRIN)              │
  │          ↳ UPDATE accounts (HOT update, fillfactor=70)            │
  │          ↳ Outbox INSERT (same txn)                               │
  │                                                                   │
  │  pgbench -c 200 -j 8 -T 300 (5 minutes sustained)               │
  │  Target: 20K TPS · p99 < 50ms · buffer hit ratio > 99%          │
  └───────────────────────────────────────────────────────────────────┘

  ┌───────────────────────────────────────────────────────────────────┐
  │  Read path (80K QPS target):                                      │
  │                                                                   │
  │  k6 → HAProxy :5001 → Spring Boot :8080 → pg-replica1 :5433      │
  │        ↳ SELECT balance FROM accounts WHERE account_id = ?        │
  │          (Index-Only Scan on covering index)                      │
  │          ↳ served from shared_buffers (0 disk reads in warm state)│
  │                                                                   │
  │  k6 -u 500 -d 300s (5 minutes sustained reads)                  │
  │  Target: 80K QPS · p99 < 20ms                                    │
  └───────────────────────────────────────────────────────────────────┘

  ┌───────────────────────────────────────────────────────────────────┐
  │  Replication monitoring (Grafana dashboard):                      │
  │  ├── pg_stat_replication.replay_lag    (target: < 100ms)         │
  │  ├── pg_stat_replication.bytes_behind  (target: < 1 MB)          │
  │  ├── shared_buffers hit ratio          (target: > 99%)           │
  │  ├── WAL throughput (bytes/sec)        (observe under load)       │
  │  └── autovacuum activity               (should run regularly)     │
  └───────────────────────────────────────────────────────────────────┘

  Phase 1 Benchmark Summary (save to results file):
  ┌──────────────────────────────────────────────────────────────────┐
  │  Metric               │  Target     │  Achieved  │  ✓/✗         │
  ├──────────────────────────────────────────────────────────────────┤
  │  Write TPS            │  20,000     │  ___       │              │
  │  p99 write latency    │  < 50 ms    │  ___ ms    │              │
  │  Read QPS             │  80,000     │  ___       │              │
  │  p99 read latency     │  < 20 ms    │  ___ ms    │              │
  │  Buffer hit ratio     │  > 99%      │  ___%      │              │
  │  Replication lag      │  < 100 ms   │  ___ ms    │              │
  │  Patroni failover     │  < 30 s     │  ___ s     │              │
  │  Data loss on failover│  0 bytes    │  ___       │              │
  └──────────────────────────────────────────────────────────────────┘
```

---

### Diagram 6 — PostgreSQL vs SQL Server Week 4 Comparison *(Friday Lab)*

```
┌─────────────────────────────┬──────────────────────────┬─────────────────────────────┐
│  Concept                    │  PostgreSQL 16 + Patroni  │  SQL Server 2022 Always On  │
├─────────────────────────────┼──────────────────────────┼─────────────────────────────┤
│  HA mechanism               │  Patroni + etcd           │  Always On AG + WSFC        │
│                             │  External consensus       │  Windows Server Failover    │
│                             │  (Raft via etcd)          │  Clustering                 │
│  Leader election            │  etcd Raft (30s TTL)      │  WSFC quorum vote           │
│  Failover time              │  ~20–35s typical          │  ~20–30s typical            │
│  Failover control           │  patronictl failover      │  SSMS / PowerShell AG       │
│  Sync replica               │  synchronous_commit=on    │  Synchronous-Commit mode    │
│                             │  on named replica         │  in AG definition           │
│  Async replica              │  Default (all replicas)   │  Asynchronous-Commit mode   │
│  Read replica               │  hot_standby=on           │  Readable Secondary=YES     │
│                             │  (always readable in PG)  │  (must enable per AG)       │
│  Lag measurement            │  pg_stat_replication      │  sys.dm_hadr_database_      │
│                             │  replay_lag column        │  replica_states.log_send_   │
│                             │                           │  queue_size                 │
│  Quorum config              │  etcd 3-node Raft         │  WSFC quorum disk/cloud     │
│  Max replicas               │  Unlimited (streaming)    │  Up to 9 AG replicas        │
│  Split-brain prevention     │  etcd leader lease TTL    │  WSFC quorum vote           │
│  Platform                   │  Linux (Docker) ✅        │  Windows (native) or Linux  │
│  Routing                    │  HAProxy health check     │  AG Listener (VIP)          │
│                             │  /primary endpoint        │  DNS-based routing          │
│  Manual switchover          │  patronictl switchover    │  ALTER AVAILABILITY GROUP   │
│                             │                           │  FAILOVER                   │
│  CRDT/Sync Engines          │  Logical replication      │  No built-in CRDT           │
│                             │  for custom patterns      │  Custom merge replication   │
│  Local-First support        │  Via CDC + custom OT/CRDT │  No built-in equivalent     │
│  Week 4 SQL coverage        │  Reference platform       │  ~85% ✅                    │
└─────────────────────────────┴──────────────────────────┴─────────────────────────────┘

  Key difference: Patroni uses etcd (distributed consensus, any Linux)
                  Always On uses WSFC (Windows-native, requires AD domain)
  For Docker/Linux: Patroni is the correct choice
  For Azure/AWS SQL: Always On with cloud quorum witness
```

---

## Table of Contents

1. [Weekly Schedule](#1-weekly-schedule)
2. [Monday — DDIA Ch.6: Replication Fundamentals (30m theory + 30m lab)](#2-monday)
3. [Tuesday — Patroni HA Cluster Lab (30m theory + 30m lab)](#3-tuesday)
4. [Wednesday — Sync Engines + CRDTs + OT Theory (30m theory + 30m lab)](#4-wednesday)
5. [Thursday — Phase 1 Benchmark Sprint (60m)](#5-thursday)
6. [Friday — SQL Server Always On AG (60m)](#6-friday)
7. [Key Tradeoffs](#7-key-tradeoffs)
8. [Week 4 Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬─────────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                        │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Monday  │  30m theory +  │  DDIA Ch.6: Leader-follower, sync vs async      │
│          │  30m lab       │  pg_stat_replication lag measurement             │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Tuesday │  30m theory +  │  Patroni failover sequence, etcd Raft           │
│          │  30m lab       │  Manual failover lab + LSN verification          │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Wednesday│ 30m theory +  │  DDIA Ch.6 NEW: CRDTs, OT, Sync Engines        │
│           │ 30m lab       │  Capstone 4 OT algorithm preview                │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Thursday│  Full 60m lab  │  Phase 1 Benchmark Sprint: 20K TPS + 80K QPS   │
│          │                │  Replication lag under load, Grafana SLO        │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Friday  │  Full 60m SQL  │  SQL Server Always On AG setup + failover test  │
│          │  Server lab    │  Readable secondary, lag measurement             │
└──────────┴────────────────┴─────────────────────────────────────────────────┘
```

---

## 2. Monday

### Theory (30 min) — DDIA Ch.6: Replication Fundamentals

#### 2.1 Why Replicate? (DDIA Ch.6)

```
Three reasons for replication (DDIA Ch.6):
1. Fault tolerance: if primary dies, replica takes over
2. Scalability: distribute read QPS across multiple replicas
3. Latency: place replicas geographically close to users

The fundamental tension (DDIA Ch.6):
Every write that goes to the primary MUST eventually reach all replicas.
The question is: HOW SOON does "eventually" mean?

Synchronous: "eventually" = before COMMIT returns to client
  → Zero data loss, but high latency, primary blocks if replica down

Asynchronous: "eventually" = "some time later"
  → Low latency, but potential data loss on primary crash

Semi-synchronous (PostgreSQL): one sync replica, rest async
  → Best practical balance: 0 data loss, primary survives replica loss
```

#### 2.2 Replication Lag and Its Consequences (DDIA Ch.6)

```
DDIA distinguishes three types of read anomalies caused by replication lag:

① Read-your-own-writes (Read-After-Write consistency):
   User writes → read from async replica → sees OLD data
   Fix: after write, read from primary for 1 minute
   Or:  if URL contains user's own data → always read from primary

② Monotonic reads:
   User reads replica-A (version 7), then reads replica-B (version 5)
   User sees data go "backwards in time"
   Fix: same user always reads from same replica (sticky sessions)

③ Consistent prefix reads:
   "If I see the answer, I should see the question"
   Causally related writes may appear out of order
   Fix: related writes to same partition (same Kafka key → same broker)

Your Capstone implications:
   Financial Ledger: reads after writes MUST use primary (balance reads)
   Ride-Sharing: driver location reads can use async replica (tolerate stale)
   Commerce: order status reads MUST be consistent (read your own writes)
```

---

### Lab (30 min) — Patroni Cluster Setup + Replication Lag Measurement

```bash
# ① Start Patroni cluster (patroni.yml configs in repo)
cd C:\ddia-study\week4\docker
docker compose up -d

# Wait for primary election (~20s)
sleep 25

# ② Verify cluster state
docker exec -it pg-primary patronictl -c /etc/patroni/config.yml list
# Expected output:
# + Cluster: ddia-cluster ──────────+──────────────────────────────+────────────+
# | Member     | Host           | Role    | State   | TL | Lag in MB |
# +────────────+────────────────+---------+---------+----+-----------+
# | pg-primary | pg-primary:5432| Leader  | running |  1 |           |
# | pg-replica1| pg-replica1:5432|Replica  | running |  1 |         0 |
# | pg-replica2| pg-replica2:5432|Replica  | running |  1 |         0 |

# ③ Start pgbench load on primary (via HAProxy)
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -i -s 50 --quiet

docker exec -d pg-primary pgbench -U ddia -d labdb \
  -c 100 -j 4 -T 300 &

# ④ Measure replication lag while load is running
docker exec -it pg-primary psql -U ddia -d labdb << 'EOF'
SELECT
    application_name,
    state,
    sync_state,                                           -- sync or async
    write_lag,                                            -- WAL write lag
    flush_lag,                                            -- WAL flush lag
    replay_lag,                                           -- heap replay lag
    pg_size_pretty(
        pg_wal_lsn_diff(sent_lsn, replay_lsn)
    )                            AS bytes_behind
FROM pg_stat_replication
ORDER BY application_name;
EOF

# Save results every 10 seconds for 60 seconds
for i in $(seq 1 6); do
  docker exec pg-primary psql -U ddia -d labdb \
    -c "SELECT application_name, sync_state, replay_lag, pg_size_pretty(pg_wal_lsn_diff(sent_lsn,replay_lsn)) AS behind FROM pg_stat_replication;" \
    | tee -a C:\ddia-study\week4\results\replication_lag_${i}.txt
  sleep 10
done
```

---

## 3. Tuesday

### Theory (30 min) — Patroni Internals: etcd + Raft + HAProxy

```
┌─────────────────────────────────────────────────────────────────────────┐
│  Patroni Architecture — Who does what?                                  │
│                                                                         │
│  etcd: consensus store — holds the single source of truth              │
│  ├── Key: /patroni/ddia-cluster/leader  Value: "pg-primary"            │
│  ├── TTL: 30 seconds (loop_wait=10s × 3)                               │
│  ├── Patroni renewals: every 10s (loop_wait)                           │
│  └── Failure detection: primary stops renewing → TTL expires → election│
│                                                                         │
│  Patroni (runs inside each PG container):                               │
│  ├── On primary: acquires etcd leader key, streams WAL, renews TTL     │
│  ├── On replica: watches etcd, ready to promote if leader key expires  │
│  └── On promotion: pg_promote() → becomes writable primary            │
│                                                                         │
│  HAProxy health check endpoint:                                         │
│  GET http://pg-primary:8008/primary  → 200 if this node is leader     │
│  GET http://pg-primary:8008/replica  → 200 if this node is replica    │
│  → HAProxy routes :5000 writes to 200 on /primary                     │
│  → HAProxy routes :5001 reads  to 200 on /replica                     │
│                                                                         │
│  Patronictl commands:                                                   │
│  patronictl list             → cluster status table                    │
│  patronictl switchover       → planned switchover (rolling upgrade)    │
│  patronictl failover         → forced failover (chaos test)            │
│  patronictl reinit <member>  → rebuild replica from primary snapshot   │
└─────────────────────────────────────────────────────────────────────────┘
```

---

### Lab (30 min) — Failover Lab + LSN Verification

```bash
# ① Record primary LSN before failover
PRIMARY_LSN=$(docker exec pg-primary psql -U ddia -d labdb \
  -tAc "SELECT pg_current_wal_lsn();")
echo "Primary LSN before failover: $PRIMARY_LSN"

# ② Record what replica-1 (sync) has received
REPLICA1_LSN=$(docker exec pg-replica1 psql -U ddia -d labdb \
  -tAc "SELECT pg_last_wal_receive_lsn();")
echo "Replica-1 LSN before failover: $REPLICA1_LSN"

# Both should be IDENTICAL (sync replica) ✅

# ③ Kill primary under load
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 50 -j 4 -T 120 &
PGBENCH_PID=$!
sleep 30

# Kill primary container
START=$(date +%s)
docker stop pg-primary
echo "Primary killed at: $(date)"

# ④ Watch Patroni elect new leader
watch -n 1 'docker exec pg-replica1 patronictl \
  -c /etc/patroni/config.yml list 2>/dev/null'

# ⑤ Record failover completion time
until docker exec pg-replica1 psql -U ddia -h localhost -p 5433 \
  -tAc "SELECT pg_is_in_recovery();" 2>/dev/null | grep -q 'f'; do
  sleep 1
done
END=$(date +%s)
echo "Failover completed in $((END-START)) seconds"

# ⑥ Verify data continuity (LSN comparison)
NEW_PRIMARY_LSN=$(docker exec pg-replica1 psql -U ddia -d labdb \
  -tAc "SELECT pg_current_wal_lsn();")
echo "New primary LSN: $NEW_PRIMARY_LSN"
echo "Old primary LSN: $PRIMARY_LSN"
# Since replica-1 was synchronous: LSNs should match ✅

# ⑦ Rejoin old primary as replica
docker start pg-primary
sleep 10
docker exec -it pg-replica1 patronictl -c /etc/patroni/config.yml list
# Should show pg-primary rejoined as Replica

# ⑧ Manual planned switchover (patronictl method)
docker exec -it pg-replica1 patronictl -c /etc/patroni/config.yml \
  switchover --master pg-replica1 --candidate pg-primary --force
# Switches back to original primary — zero downtime planned maintenance

wait $PGBENCH_PID
```

---

## 4. Wednesday

### Theory (30 min) — DDIA Ch.6 NEW: Sync Engines + Local-First Software

DDIA's 2nd edition adds a substantial section on conflict resolution that was missing from the 1st edition. This is directly relevant to Capstone 4 (Collaborative Document Platform).

```
DDIA Ch.6 p.226 — "Automatic conflict resolution ensures that all replicas
converge to the same state — that is, all replicas that have processed the
same set of writes have the same state, regardless of the order in which
the writes arrived. Combining eventual consistency with a convergence
guarantee is known as strong eventual consistency."

Key CRDT properties (DDIA Ch.6 p.226):
1. Counter CRDT: increment/decrement tracked per replica → merge = sum
2. Set CRDT:     additions tracked → merge = union (with tombstones for deletes)
3. Text CRDT:    characters have unique IDs → merge = deterministic ordering

The "shopping cart" example (DDIA Ch.6 p.224):
  Concurrent adds to cart → LWW: one add is lost ❌
  CRDT set union:          → both adds preserved ✅
  CRDT with tombstones:    → deleted items NOT resurrected ✅

Why DDIA includes CRDTs in Replication chapter:
Multi-leader replication = concurrent writes = need conflict resolution
CRDTs/OT = automatic conflict resolution for common data types
→ Foundation for understanding Capstone 4's OT engine design
```

---

### Lab (30 min) — OT Algorithm Preview for Capstone 4

```java
// OT Transform — the core of Capstone 4's document engine
// Run as a standalone Java class to verify convergence

public class OTPreview {

    record Op(String type, int pos, String text, int len) {
        static Op insert(int pos, String text) { return new Op("ins", pos, text, 0); }
        static Op delete(int pos, int len)     { return new Op("del", pos, "", len); }
    }

    // Transform op A against concurrent op B (B was applied to server first)
    static Op transform(Op a, Op b) {
        if ("ins".equals(a.type()) && "ins".equals(b.type())) {
            // Both insertions: if B inserts before A's position, shift A right
            if (b.pos() <= a.pos()) {
                return Op.insert(a.pos() + b.text().length(), a.text());
            }
        } else if ("ins".equals(a.type()) && "del".equals(b.type())) {
            // B deleted content before A's insertion
            int bEnd = b.pos() + b.len();
            if (bEnd <= a.pos()) {
                // B's deletion entirely before A: shift A left
                return Op.insert(a.pos() - b.len(), a.text());
            } else if (b.pos() < a.pos()) {
                // B's deletion overlaps A's position: clamp to deletion start
                return Op.insert(b.pos(), a.text());
            }
        }
        return a; // no transformation needed
    }

    // Apply op to string
    static String apply(String text, Op op) {
        return switch (op.type()) {
            case "ins" -> text.substring(0, op.pos()) + op.text() + text.substring(op.pos());
            case "del" -> text.substring(0, op.pos()) + text.substring(op.pos() + op.len());
            default -> text;
        };
    }

    public static void main(String[] args) {
        // DDIA Ch.6 Figure 6-11 example: "ice" → "nice!" via two concurrent edits
        String initial = "ice";
        System.out.println("Initial: \"" + initial + "\"");

        // Alice: insert 'n' at pos 0
        Op alice = Op.insert(0, "n");  // "nice"
        // Bob:   insert '!' at pos 3
        Op bob   = Op.insert(3, "!");  // "ice!"

        // Server sees Alice first: apply Alice's op
        String afterAlice = apply(initial, alice);
        System.out.println("After Alice: \"" + afterAlice + "\"");

        // Bob's op arrives with stale pos=3 (based on "ice")
        // Must transform against Alice's op (which shifted everything right by 1)
        Op bobTransformed = transform(bob, alice);
        System.out.println("Bob's op transformed: pos " + bob.pos() + " → " + bobTransformed.pos());

        // Apply transformed Bob's op
        String finalText = apply(afterAlice, bobTransformed);
        System.out.println("Final result: \"" + finalText + "\"");
        System.out.println("Expected:     \"nice!\"");
        System.out.println("Converged: " + "nice!".equals(finalText)); // true ✅
    }
}
```

```bash
# Run the OT preview
cd C:\ddia-study\week4 && java OTPreview.java
# Expected output:
# Initial: "ice"
# After Alice: "nice"
# Bob's op transformed: pos 3 → 4
# Final result: "nice!"
# Converged: true ✅
```

---

## 5. Thursday

### Full Lab (60 min) — Phase 1 Benchmark Sprint

```bash
# ═══════════════════════════════════════════════════════════════════
# PHASE 1 BENCHMARK — 20K TPS writes + 80K QPS reads
# ═══════════════════════════════════════════════════════════════════

# ① Initialize pgbench at scale=200 (≈ 3GB dataset)
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -i -s 200 --foreign-keys --quiet

# ② WRITE benchmark: 20K TPS target
docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 200 -j 8 -T 300 -r \
  --progress=10 \
  2>&1 | tee /tmp/phase1_write.txt

docker cp pg-primary:/tmp/phase1_write.txt \
  C:\ddia-study\week4\results\phase1_write_benchmark.txt

# ③ READ benchmark: 80K QPS target (against replica-1)
cat > /tmp/read_bench.sql << 'EOF'
\set account_id random(1, 100000)
SELECT balance, status FROM lab.accounts WHERE account_id = :account_id;
EOF

docker exec -it pg-replica1 pgbench -U ddia -d labdb \
  -c 500 -j 16 -T 300 -r \
  --progress=10 \
  -f /tmp/read_bench.sql \
  2>&1 | tee /tmp/phase1_read.txt

docker cp pg-replica1:/tmp/phase1_read.txt \
  C:\ddia-study\week4\results\phase1_read_benchmark.txt

# ④ Monitor replication lag during benchmark
watch -n 5 'docker exec pg-primary psql -U ddia -d labdb \
  -c "SELECT application_name, sync_state, replay_lag, pg_size_pretty(pg_wal_lsn_diff(sent_lsn,replay_lsn)) AS behind FROM pg_stat_replication ORDER BY application_name;"'

# ⑤ Observe buffer hit ratio under load
docker exec -it pg-primary psql -U ddia -d labdb << 'EOF'
SELECT
    relname,
    heap_blks_hit,
    heap_blks_read,
    round(heap_blks_hit * 100.0 /
          nullif(heap_blks_hit + heap_blks_read, 0), 2) AS hit_ratio
FROM pg_statio_user_tables
WHERE schemaname = 'lab'
ORDER BY heap_blks_hit + heap_blks_read DESC
LIMIT 5;
EOF

# ⑥ Chaos: Patroni failover DURING write benchmark
# (in separate terminal while benchmark runs)
# Record exact moment, measure time to resume writes
docker stop pg-primary
FAILOVER_START=$(date +%s%3N)
until docker exec pg-replica1 psql -U ddia -d labdb \
  -h localhost -p 5433 -tAc "SELECT 1;" >/dev/null 2>&1 &&
  ! docker exec pg-replica1 psql -U ddia -d labdb \
    -h localhost -p 5433 -tAc "SELECT pg_is_in_recovery();" | grep -q t; do
  sleep 0.5
done
FAILOVER_END=$(date +%s%3N)
echo "Failover time: $((FAILOVER_END - FAILOVER_START)) ms"

# Restart old primary as replica
docker start pg-primary
```

---

## 6. Friday

### Full Lab (60 min) — SQL Server Always On Availability Group

#### 6.1 Always On AG Setup — Two SQL Server Instances in Docker (20 min)

```yaml
# C:\ddia-study\week4\docker\docker-compose-sqlsv.yml
services:
  sqlsv-primary:
    image: mcr.microsoft.com/mssql/server:2022-latest
    container_name: sqlsv-primary
    networks: [ddia-net]
    hostname: sqlsv-primary     # AG requires matching hostname
    environment:
      ACCEPT_EULA: "Y"
      MSSQL_PID: Developer
      MSSQL_SA_PASSWORD: "Ddia@Lab2025!"
      MSSQL_AGENT_ENABLED: "true"   # SQL Agent needed for AG
    ports: ["1433:1433"]
    deploy: { resources: { limits: { memory: 4G } } }

  sqlsv-replica:
    image: mcr.microsoft.com/mssql/server:2022-latest
    container_name: sqlsv-replica
    networks: [ddia-net]
    hostname: sqlsv-replica
    environment:
      ACCEPT_EULA: "Y"
      MSSQL_PID: Developer
      MSSQL_SA_PASSWORD: "Ddia@Lab2025!"
      MSSQL_AGENT_ENABLED: "true"
    ports: ["1434:1433"]
    deploy: { resources: { limits: { memory: 4G } } }
```

```bash
docker compose -f docker-compose-sqlsv.yml up -d
```

#### 6.2 Configure Always On AG (25 min)

```sql
-- ──────────────────────────────────────────────────────────────────
-- Run on BOTH instances: enable Always On
-- ──────────────────────────────────────────────────────────────────
-- First: enable Always On via environment or:
-- /opt/mssql/bin/mssql-conf set hadr.hadrenabled 1

-- ── On sqlsv-primary (:1433) ─────────────────────────────────────
-- Step 1: Create database for AG
CREATE DATABASE ddia_ag;
GO
ALTER DATABASE ddia_ag SET RECOVERY FULL;  -- Must be FULL for AG
BACKUP DATABASE ddia_ag TO DISK = '/var/opt/mssql/backup/ddia_ag.bak';
GO

-- Step 2: Create endpoint for AG communication
CREATE ENDPOINT [AG_Endpoint]
    STATE = STARTED
    AS TCP (LISTENER_PORT = 5022)
    FOR DATA_MIRRORING (ROLE = ALL, AUTHENTICATION = WINDOWS NEGOTIATE);
GO

-- Step 3: Create the Availability Group
CREATE AVAILABILITY GROUP [DDIA_AG]
WITH (
    AUTOMATED_BACKUP_PREFERENCE = SECONDARY,
    DB_FAILOVER = ON,
    DTC_SUPPORT = NONE
)
FOR DATABASE ddia_ag
REPLICA ON
    -- Primary: synchronous commit (0 data loss)
    N'sqlsv-primary' WITH (
        ENDPOINT_URL     = N'TCP://sqlsv-primary:5022',
        AVAILABILITY_MODE = SYNCHRONOUS_COMMIT,    -- = PostgreSQL sync replica
        FAILOVER_MODE    = AUTOMATIC,
        READABLE_SECONDARY = NO
    ),
    -- Secondary: readable (= PostgreSQL hot_standby)
    N'sqlsv-replica' WITH (
        ENDPOINT_URL     = N'TCP://sqlsv-replica:5022',
        AVAILABILITY_MODE = SYNCHRONOUS_COMMIT,
        FAILOVER_MODE    = AUTOMATIC,
        READABLE_SECONDARY = READ_ONLY             -- = PostgreSQL hot standby
    );
GO

-- ── On sqlsv-replica (:1434) ─────────────────────────────────────
-- Restore backup (required for AG join)
RESTORE DATABASE ddia_ag FROM DISK = '/var/opt/mssql/backup/ddia_ag.bak'
    WITH NORECOVERY;  -- NORECOVERY = stays in standby mode for AG

-- Join the AG
ALTER AVAILABILITY GROUP [DDIA_AG] JOIN;
ALTER DATABASE ddia_ag SET HADR AVAILABILITY GROUP = [DDIA_AG];
GO
```

#### 6.3 Measure Replication Lag + Readable Secondary (15 min)

```sql
-- ── On sqlsv-primary (:1433) ─────────────────────────────────────
-- Equivalent of PostgreSQL pg_stat_replication

SELECT
    ag.name                                AS ag_name,
    ar.replica_server_name,
    ar.availability_mode_desc,             -- SYNCHRONOUS_COMMIT / ASYNCHRONOUS
    rs.is_local,
    rs.role_desc,                          -- PRIMARY / SECONDARY
    drs.synchronization_state_desc,        -- SYNCHRONIZED / SYNCHRONIZING
    drs.log_send_queue_size,               -- bytes waiting to be sent (= bytes_behind in PG)
    drs.redo_queue_size,                   -- bytes waiting to be applied (= replay_lag in PG)
    drs.redo_rate,                         -- bytes applied per second
    drs.last_redone_time                   -- when replica last applied WAL
FROM sys.availability_groups ag
JOIN sys.availability_replicas ar ON ag.group_id = ar.group_id
JOIN sys.dm_hadr_availability_replica_states rs ON ar.replica_id = rs.replica_id
JOIN sys.dm_hadr_database_replica_states drs ON ar.replica_id = drs.replica_id
ORDER BY ar.replica_server_name;

-- Insert some data and observe lag
INSERT INTO ddia_ag.dbo.orders (customer_id, amount, status)
SELECT ABS(CHECKSUM(NEWID())) % 100 + 1, 100.00, 'PENDING'
FROM sys.all_objects;
GO

-- Re-check: log_send_queue_size should drop to 0 quickly (synchronous)

-- ── On sqlsv-replica (:1434) — readable secondary ────────────────
-- READ-ONLY connection to secondary (equivalent of PG hot standby)
-- Connect with ApplicationIntent=ReadOnly in connection string:
-- Server=sqlsv-replica,1434;Database=ddia_ag;ApplicationIntent=ReadOnly

SELECT count(*) FROM dbo.orders;  -- reads from secondary ✅

-- Verify we're on the secondary
SELECT
    SERVERPROPERTY('ServerName')             AS server,
    sys.fn_hadr_is_primary_replica('ddia_ag') AS is_primary; -- 0 = secondary

-- ── Planned failover (patronictl switchover equivalent) ──────────
-- On primary: initiate planned failover
ALTER AVAILABILITY GROUP [DDIA_AG] FAILOVER;
GO
-- sqlsv-replica becomes new primary, sqlsv-primary becomes secondary
-- Same concept as: patronictl switchover ddia-cluster
```

---

## 7. Key Tradeoffs

**Synchronous replica: 0 data loss at the cost of latency.** With `synchronous_commit=on` and a named synchronous replica, COMMIT waits for the replica to write and flush WAL before returning to the client. This adds one network round-trip to every write (~1ms on LAN). For a financial ledger, this is mandatory. For a metrics pipeline, it would be counterproductive.

**Patroni + etcd vs Always On AG + WSFC: Linux-native vs Windows-native HA.** Patroni runs anywhere PostgreSQL runs — Docker, bare metal, Kubernetes. It uses etcd as an external Raft consensus store (not coupled to any OS). Always On requires Windows Server Failover Clustering (WSFC) for quorum — in Docker environments, you use a cloud witness or file share quorum instead. Both achieve ~20–35 second automatic failover. Choose Patroni for microservice-oriented cloud deployments; Always On for enterprises already on Windows Server.

**CRDTs give automatic convergence at the cost of larger messages.** A CRDT-based text document assigns a unique ID to every character. These IDs must be transmitted with every operation. For 1,000 concurrent editors on a 10,000-character document, CRDT message overhead is 10–50× larger than OT integer positions. Server-OT (Capstone 4's choice) uses integer positions that are meaningless without total order — Kafka provides this total order, making OT the correct choice when a server is always available.

**"Local-First Software" is an architectural commitment, not a feature add.** Building an application that works offline-first with CRDT-based sync is a complete architectural decision made at day one. You cannot retrofit local-first onto an application designed for always-online. Capstone 4 is explicitly NOT local-first — it requires the server (and Kafka) for total ordering of operations. This is the correct trade-off given the study timeline.

**Replication lag is not a constant — it varies with write rate.** Under light load, async replica lag may be 5ms. Under 20K TPS pgbench, lag may reach 500ms on the same hardware. Monitor `pg_stat_replication.replay_lag` under your target load, not in a quiet system. Design your read-your-own-writes strategy around worst-case lag, not average lag.

---

## 8. Self-Assessment

1. Your financial ledger has primary + 1 synchronous + 1 asynchronous replica. The synchronous replica goes down. Describe exactly what happens to write throughput if `synchronous_commit=on` with `synchronous_standby_names='replica1'`. How would you configure it to degrade gracefully?

2. Under 20K TPS pgbench, your async replica shows `replay_lag=450ms`. A user writes to primary at T=0 and reads from the async replica at T=100ms. What do they see? What is the fix if they must read their own write?

3. Walk through the Patroni failover sequence step by step: what role does etcd play, what is `loop_wait`, how does HAProxy detect the new primary, and how does Spring Boot's HikariCP reconnect?

4. Alice and Bob both type into a shared document starting with "ice" while offline. Alice inserts 'n' at position 0 ("nice"), Bob inserts '!' at position 3 ("ice!"). The server applies Alice's operation first. Without OT, what does Bob's operation produce? With OT (transform Bob against Alice), what is the correct result?

5. Explain the difference between CRDT text and OT text in terms of: message size, server requirements, and convergence guarantees. Why is Server-OT correct for Capstone 4 (which has Kafka as a total-order log)?

6. SQL Server Always On synchronous commit mode vs PostgreSQL synchronous replica: compare the quorum mechanism, the failover trigger, and the lag measurement DMV/view. Which requires OS-level infrastructure that the other does not?

---

## 9. Further Reading

### DDIA 2nd Edition — Sections

| Pages | Topic | Priority |
|---|---|---|
| Ch.6 pp.195–242 | Replication — full chapter | **Critical** |
| Ch.6 pp.204–210 | Handling node outages, failover | High |
| Ch.6 pp.210–215 | Replication lag, read-after-write | High |
| Ch.6 pp.226–229 | CRDTs and OT — conflict resolution (NEW) | High |

### PostgreSQL Documentation
- [Patroni Documentation](https://patroni.readthedocs.io/) — configuration, REST API, patronictl commands
- [pg_stat_replication](https://www.postgresql.org/docs/16/monitoring-stats.html#MONITORING-PG-STAT-REPLICATION-VIEW) — replication lag columns
- [Streaming Replication](https://www.postgresql.org/docs/16/warm-standby.html) — recovery.conf, wal_sender_timeout
- [Synchronous Replication](https://www.postgresql.org/docs/16/warm-standby.html#SYNCHRONOUS-REPLICATION) — synchronous_standby_names

### SQL Server Documentation
- [Always On Availability Groups](https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/always-on-availability-groups-sql-server) — AG architecture
- [sys.dm_hadr_database_replica_states](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-hadr-database-replica-states-transact-sql) — log_send_queue_size, redo_queue_size

### Deep-Dive Resources
- **"The Internals of PostgreSQL Ch.11 — Streaming Replication"** — Hironobu Suzuki (interdb.jp)
- **"Designing for Local-First Software"** — Martin Kleppmann et al. (2019 paper) — CRDT foundations
- **"Y.js CRDT"** — github.com/yjs/yjs — the production CRDT library Capstone 4 could use
- **"ShareDB (Server-OT)"** — share.github.io/sharedb — the OT approach Capstone 4 uses

### Next Week Preview
Week 5 starts Phase 2: **DDIA Ch.7 Sharding** (new chapter name) with multitenancy patterns and global secondary indexes. SQL Server: table partitioning and Row-Level Security for multitenancy. The Patroni cluster from Week 4 becomes the foundation for the Capstone 1 database layer.
