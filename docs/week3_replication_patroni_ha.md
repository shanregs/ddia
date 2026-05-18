# Week 3 — Replication, Patroni HA & Isolation Levels

> **Phase 1 | Dates: Jun 1–7 | DDIA Ch.5 — Replication**
> **Udemy: Streaming Replication, High Availability, Transactions & Locking**

---

## Table of Contents

1. [Theory — DDIA Ch.5: Replication](#1-theory--ddia-ch5-replication)
2. [Theory — Patroni HA Architecture](#2-theory--patroni-ha-architecture)
3. [Theory — Isolation Levels & Deadlocks](#3-theory--isolation-levels--deadlocks)
4. [Infrastructure — Patroni Cluster Setup](#4-infrastructure--patroni-cluster-setup)
5. [Infrastructure Topology Diagrams](#5-infrastructure-topology-diagrams)
6. [Practice Labs](#6-practice-labs)
7. [Spring Boot Integration](#7-spring-boot-integration)
8. [Key Tradeoffs](#8-key-tradeoffs)
9. [Week 3 Self-Assessment](#9-week-3-self-assessment)
10. [Further Reading & External References](#10-further-reading--external-references)

---

## 1. Theory — DDIA Ch.5: Replication

### 1.1 Replication Fundamentals

```
┌─────────────────────────────────────────────────────────────────┐
│              Replication Modes Comparison                       │
│                                                                 │
│  SYNCHRONOUS REPLICATION:                                       │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Client → Primary → WAL flush → ACK to replica           │  │
│  │                               → wait for replica ACK     │  │
│  │                               → ACK to client            │  │
│  │                                                          │  │
│  │  Guarantee: No data loss if primary fails                 │  │
│  │  Cost:      Added latency = replica network RTT          │  │
│  │  Use for:   Capstone 1 replica (financial ledger)         │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  ASYNCHRONOUS REPLICATION:                                      │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Client → Primary → WAL flush → ACK to client            │  │
│  │                               → eventually send to rep   │  │
│  │                                                          │  │
│  │  Guarantee: Primary persists data; replica may lag        │  │
│  │  Risk:      Failover to async replica → data loss window  │  │
│  │  Use for:   Analytics read replica, reporting queries     │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  REPLICATION LAG CAUSES:                                        │
│  1. Network bandwidth saturation (WAL rate > NIC throughput)   │
│  2. Replica CPU saturated (apply WAL slower than receive)      │
│  3. Long-running query on replica blocking WAL apply           │
│  4. hot_standby_feedback=on holding back VACUUM on primary     │
│                                                                 │
│  MEASURE LAG:                                                   │
│  SELECT                                                         │
│      application_name,                                          │
│      pg_wal_lsn_diff(pg_current_wal_lsn(), sent_lsn)          │
│          AS send_lag_bytes,                                     │
│      pg_wal_lsn_diff(sent_lsn, replay_lsn)                    │
│          AS replay_lag_bytes,                                   │
│      write_lag, flush_lag, replay_lag                          │
│  FROM pg_stat_replication;                                      │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 Replication Log Types

```
┌─────────────────────────────────────────────────────────────────┐
│              PostgreSQL Replication Log Internals               │
│                                                                 │
│  Statement-based (not used in PG):                             │
│    Replicate: UPDATE orders SET status='DONE' WHERE id=1       │
│    Risk: non-deterministic functions (now(), random())         │
│                                                                 │
│  Row-based (WAL streaming — PostgreSQL default):               │
│    Replicate: before=(id:1,status:PENDING) after=(id:1,DONE)  │
│    Safe: deterministic, captures exact bytes changed           │
│    Used by: streaming replication + Debezium CDC               │
│                                                                 │
│  Logical replication (wal_level=logical):                      │
│    Like row-based but decoded to logical row format             │
│    Used by: pgoutput plugin → Debezium → Kafka                 │
│    Allows: selective table replication, cross-version compat   │
│                                                                 │
│  WAL SENDER PROCESS:                                            │
│    Runs on primary — one per replica                           │
│    Reads WAL, sends to replica's WAL RECEIVER                  │
│    max_wal_senders = max concurrent replicas                   │
│                                                                 │
│  REPLICATION SLOT:                                              │
│    Prevents primary from deleting WAL segments                  │
│    that replica hasn't consumed yet.                            │
│    RISK: if replica disconnects, WAL accumulates → disk full!  │
│    Monitor: pg_replication_slots.pg_size_pretty(               │
│               pg_wal_lsn_diff(pg_current_wal_lsn(),            │
│               restart_lsn)) AS slot_lag                        │
└─────────────────────────────────────────────────────────────────┘
```

### 1.3 Read-Your-Writes & Monotonic Reads

```
┌─────────────────────────────────────────────────────────────────┐
│              Replication Lag Consistency Problems               │
│                                                                 │
│  READ-YOUR-WRITES VIOLATION:                                    │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  User writes profile update → primary                    │  │
│  │  User immediately reads from async replica              │  │
│  │  Replica hasn't applied the update yet                   │  │
│  │  User sees old profile → "my update was lost!"          │  │
│  │                                                          │  │
│  │  FIX: Route writes AND reads-after-writes to primary     │  │
│  │  OR: Use synchronous replica for all reads               │  │
│  │  OR: Read from primary for 1s after write commit         │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  MONOTONIC READS VIOLATION:                                     │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Request 1 → Replica A (lag=0ms):  sees comment          │  │
│  │  Request 2 → Replica B (lag=2s):   doesn't see comment   │  │
│  │  From user's view: comment appeared then disappeared      │  │
│  │                                                          │  │
│  │  FIX: Sticky sessions (route user to same replica)       │  │
│  │  OR: HAProxy cookie-based backend affinity               │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  YOUR STACK SOLUTION (Capstone 1):                              │
│  All writes → primary (via Patroni/HAProxy port 5000)          │
│  Read replicas → HAProxy port 5001 (round-robin replicas)      │
│  Balance reads → always to primary (no stale balance!)         │
│  Report reads → replicas acceptable (slight lag OK)            │
└─────────────────────────────────────────────────────────────────┘
```

---

## 2. Theory — Patroni HA Architecture

### 2.1 Patroni Component Roles

```
┌─────────────────────────────────────────────────────────────────┐
│              Patroni HA Cluster Architecture                    │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                    HAProxy                               │   │
│  │  port 5000 → Primary ONLY (write endpoint)              │   │
│  │  port 5001 → Any healthy replica (read load balance)    │   │
│  │  port 7000 → HAProxy stats dashboard                    │   │
│  │  Health check: Patroni REST API /primary /replica        │   │
│  └──────────────┬────────────────────────────────┬──────────┘   │
│                 │                                │             │
│    ┌────────────▼──────────┐   ┌────────────────▼─────────┐   │
│    │   PostgreSQL Primary   │   │  PostgreSQL Replica 1    │   │
│    │   Patroni agent        │   │  Patroni agent           │   │
│    │   port 5432 (PG)       │   │  port 5432 (PG)          │   │
│    │   port 8008 (REST API) │   │  port 8008 (REST API)    │   │
│    │                        │   │  synchronous_standby     │   │
│    │   Holds leader LEASE   │   │                          │   │
│    │   in etcd              │   │                          │   │
│    └────────────┬──────────┘   └──────────────────────────┘   │
│                 │                                               │
│    ┌────────────▼──────────────────────────────────────────┐   │
│    │              etcd Cluster (3 nodes)                   │   │
│    │  Raft consensus — leader election                     │   │
│    │  Stores: Patroni leader key + TTL (30s default)       │   │
│    │  Patroni checks key every 10s (loop_wait)             │   │
│    │  If key missing: election among candidates            │   │
│    │  Winner writes key → becomes new primary              │   │
│    └───────────────────────────────────────────────────────┘   │
│                                                                 │
│  FAILOVER SEQUENCE:                                             │
│  1. Primary crash → Patroni leader key expires (TTL=30s)       │
│  2. Replicas detect missing key via etcd watch                  │
│  3. Candidate with highest LSN wins election                   │
│  4. Winner promotes: pg_promote() → new primary                 │
│  5. Other replicas reattach: pg_rewind + streaming             │
│  6. HAProxy health check detects new primary (/primary returns) │
│  7. Write traffic redirects automatically                       │
│  Total time: ~10–30 seconds                                     │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 Why etcd? Raft Consensus for Leader Election

```
┌─────────────────────────────────────────────────────────────────┐
│              etcd + Raft — Patroni's Brain                      │
│                                                                 │
│  3-node etcd cluster:                                           │
│  ┌─────────┐   ┌─────────┐   ┌─────────┐                      │
│  │ etcd-1  │   │ etcd-2  │   │ etcd-3  │                      │
│  │(leader) │──▶│(follower│──▶│(follower│                      │
│  └─────────┘   └─────────┘   └─────────┘                      │
│                                                                 │
│  Raft ensures: only ONE leader at a time                       │
│  Quorum = floor(3/2)+1 = 2 nodes must agree                    │
│  If 1 node fails: 2/3 quorum = still operational               │
│  If 2 nodes fail: 1/3 quorum = BLOCKED (no writes)            │
│                                                                 │
│  Patroni leader key:                                            │
│    /service/ddia-cluster/leader = "pg-primary"                  │
│    TTL = 30 seconds                                             │
│    Primary must renew every 10s (loop_wait)                    │
│    If primary can't reach etcd → it steps down (safe)          │
│                                                                 │
│  SPLIT-BRAIN PREVENTION:                                        │
│  If network partitions primary from etcd:                       │
│  → Primary cannot renew leader key                             │
│  → Primary demotes itself (pg_ctl promote is NOT called)       │
│  → Old primary stops accepting writes after TTL expires        │
│  → Replica wins election via etcd quorum                       │
│  → No two nodes believe they are primary simultaneously        │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Theory — Isolation Levels & Deadlocks

### 3.1 Full Isolation Level Matrix

```
┌──────────────────────────────────────────────────────────────────┐
│         SQL Isolation Level vs Anomaly Prevention                │
├──────────────────┬────────────────┬─────────────┬───────────────┤
│  Isolation Level │  Dirty Read    │  Non-repet  │  Phantom Read │
│                  │  (read dirty)  │  Read       │               │
├──────────────────┼────────────────┼─────────────┼───────────────┤
│  READ UNCOMMITTED│  Possible      │  Possible   │  Possible     │
│  (PG: = RC)      │  (not in PG)  │             │               │
├──────────────────┼────────────────┼─────────────┼───────────────┤
│  READ COMMITTED  │  Prevented ✅  │  Possible ⚠ │  Possible ⚠  │
│  (PG default)    │                │             │               │
├──────────────────┼────────────────┼─────────────┼───────────────┤
│  REPEATABLE READ │  Prevented ✅  │  Prevented ✅│  Prevented ✅ │
│  (PG: SSI light) │                │             │  (extra in PG)│
├──────────────────┼────────────────┼─────────────┼───────────────┤
│  SERIALIZABLE    │  Prevented ✅  │  Prevented ✅│  Prevented ✅ │
│  (PG: SSI full)  │                │             │  + write skew │
└──────────────────┴────────────────┴─────────────┴───────────────┘

WRITE SKEW (not in SQL standard — DDIA Ch.7):
  Txn A reads row set → makes decision → writes different row
  Txn B does same simultaneously → both valid individually
  Combined result violates invariant (e.g., both doctors off-call)
  Only SERIALIZABLE prevents this.

For Capstone 1 (ledger): use SERIALIZABLE for balance checks
or use optimistic locking (version column) with READ COMMITTED.
Both prevent double-spend — optimistic locking is faster.
```

### 3.2 Deadlock Detection

```sql
-- Classic deadlock pattern — DO NOT RUN BOTH AT ONCE
-- Session A:
BEGIN;
UPDATE lab.orders SET status='A' WHERE order_id=1;  -- locks row 1
-- (pause here)
UPDATE lab.orders SET status='A' WHERE order_id=2;  -- waits for row 2

-- Session B (simultaneously):
BEGIN;
UPDATE lab.orders SET status='B' WHERE order_id=2;  -- locks row 2
-- (pause here)
UPDATE lab.orders SET status='B' WHERE order_id=1;  -- waits for row 1

-- PostgreSQL detects cycle after deadlock_timeout (default 1s)
-- ERROR:  deadlock detected
-- DETAIL: Process 1234 waits for ShareLock on transaction 5678
-- HINT:   See server log for details

-- OBSERVE locks in real time:
SELECT
    pid,
    relation::regclass AS table_name,
    mode,
    granted,
    query
FROM pg_locks l
JOIN pg_stat_activity sa USING (pid)
WHERE relation IS NOT NULL
  AND relation::regclass::text LIKE '%orders%';

-- PREVENTION: always acquire locks in consistent order
-- Always update lower order_id first:
BEGIN;
UPDATE lab.orders SET status='DONE'
WHERE order_id IN (1, 2)  -- ORDER matters
ORDER BY order_id;        -- PG processes IN ORDER with FOR UPDATE
COMMIT;
```

---

## 4. Infrastructure — Patroni Cluster Setup

### 4.1 Directory Structure

```powershell
mkdir C:\ddia-study\week3\docker
mkdir C:\ddia-study\week3\docker\patroni
mkdir C:\ddia-study\week3\docker\haproxy
mkdir C:\ddia-study\week3\results
```

### 4.2 Full Docker Compose — Patroni + etcd + HAProxy

**`C:\ddia-study\week3\docker\docker-compose.yml`:**

```yaml
version: '3.9'

networks:
  patroni-net:
    driver: bridge
    ipam:
      config:
        - subnet: 172.20.0.0/24

volumes:
  pg_primary_data:
  pg_replica1_data:
  pg_replica2_data:
  etcd1_data:
  etcd2_data:
  etcd3_data:
  prometheus_data:
  grafana_data:

services:

  # ─────────────────────────────────────────────────────────────
  # etcd cluster — 3 nodes for Raft quorum
  # ─────────────────────────────────────────────────────────────
  etcd1:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: etcd1
    networks:
      patroni-net:
        ipv4_address: 172.20.0.10
    environment:
      ETCD_NAME: etcd1
      ETCD_DATA_DIR: /etcd-data
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://172.20.0.10:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://172.20.0.10:2380
      ETCD_INITIAL_CLUSTER: etcd1=http://172.20.0.10:2380,etcd2=http://172.20.0.11:2380,etcd3=http://172.20.0.12:2380
      ETCD_INITIAL_CLUSTER_TOKEN: ddia-etcd-cluster
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes:
      - etcd1_data:/etcd-data
    ports:
      - "2379:2379"

  etcd2:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: etcd2
    networks:
      patroni-net:
        ipv4_address: 172.20.0.11
    environment:
      ETCD_NAME: etcd2
      ETCD_DATA_DIR: /etcd-data
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://172.20.0.11:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://172.20.0.11:2380
      ETCD_INITIAL_CLUSTER: etcd1=http://172.20.0.10:2380,etcd2=http://172.20.0.11:2380,etcd3=http://172.20.0.12:2380
      ETCD_INITIAL_CLUSTER_TOKEN: ddia-etcd-cluster
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes:
      - etcd2_data:/etcd-data

  etcd3:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: etcd3
    networks:
      patroni-net:
        ipv4_address: 172.20.0.12
    environment:
      ETCD_NAME: etcd3
      ETCD_DATA_DIR: /etcd-data
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://172.20.0.12:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://172.20.0.12:2380
      ETCD_INITIAL_CLUSTER: etcd1=http://172.20.0.10:2380,etcd2=http://172.20.0.11:2380,etcd3=http://172.20.0.12:2380
      ETCD_INITIAL_CLUSTER_TOKEN: ddia-etcd-cluster
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes:
      - etcd3_data:/etcd-data

  # ─────────────────────────────────────────────────────────────
  # PostgreSQL Primary + Patroni agent
  # ─────────────────────────────────────────────────────────────
  pg-primary:
    image: patroni/patroni:3.3.0
    container_name: pg-primary
    networks:
      patroni-net:
        ipv4_address: 172.20.0.20
    environment:
      PATRONI_NAME: pg-primary
      PATRONI_POSTGRESQL_CONNECT_ADDRESS: 172.20.0.20:5432
      PATRONI_RESTAPI_CONNECT_ADDRESS: 172.20.0.20:8008
      PATRONI_ETCD3_HOSTS: "172.20.0.10:2379,172.20.0.11:2379,172.20.0.12:2379"
      PATRONI_POSTGRESQL_DATA_DIR: /var/lib/postgresql/data
      PATRONI_SUPERUSER_USERNAME: postgres
      PATRONI_SUPERUSER_PASSWORD: postgres_secret
      PATRONI_REPLICATION_USERNAME: replicator
      PATRONI_REPLICATION_PASSWORD: replicator_secret
      PATRONICTL_CONFIG_FILE: /etc/patroni/config.yml
    volumes:
      - pg_primary_data:/var/lib/postgresql/data
      - ./patroni/primary.yml:/etc/patroni/config.yml
    ports:
      - "5432:5432"
      - "8008:8008"
    depends_on: [etcd1, etcd2, etcd3]
    deploy:
      resources:
        limits:
          memory: 8G

  pg-replica1:
    image: patroni/patroni:3.3.0
    container_name: pg-replica1
    networks:
      patroni-net:
        ipv4_address: 172.20.0.21
    environment:
      PATRONI_NAME: pg-replica1
      PATRONI_POSTGRESQL_CONNECT_ADDRESS: 172.20.0.21:5432
      PATRONI_RESTAPI_CONNECT_ADDRESS: 172.20.0.21:8008
      PATRONI_ETCD3_HOSTS: "172.20.0.10:2379,172.20.0.11:2379,172.20.0.12:2379"
      PATRONI_POSTGRESQL_DATA_DIR: /var/lib/postgresql/data
      PATRONI_SUPERUSER_USERNAME: postgres
      PATRONI_SUPERUSER_PASSWORD: postgres_secret
      PATRONI_REPLICATION_USERNAME: replicator
      PATRONI_REPLICATION_PASSWORD: replicator_secret
    volumes:
      - pg_replica1_data:/var/lib/postgresql/data
      - ./patroni/replica.yml:/etc/patroni/config.yml
    ports:
      - "5433:5432"
      - "8009:8008"
    depends_on: [pg-primary]

  pg-replica2:
    image: patroni/patroni:3.3.0
    container_name: pg-replica2
    networks:
      patroni-net:
        ipv4_address: 172.20.0.22
    environment:
      PATRONI_NAME: pg-replica2
      PATRONI_POSTGRESQL_CONNECT_ADDRESS: 172.20.0.22:5432
      PATRONI_RESTAPI_CONNECT_ADDRESS: 172.20.0.22:8008
      PATRONI_ETCD3_HOSTS: "172.20.0.10:2379,172.20.0.11:2379,172.20.0.12:2379"
      PATRONI_POSTGRESQL_DATA_DIR: /var/lib/postgresql/data
      PATRONI_SUPERUSER_USERNAME: postgres
      PATRONI_SUPERUSER_PASSWORD: postgres_secret
      PATRONI_REPLICATION_USERNAME: replicator
      PATRONI_REPLICATION_PASSWORD: replicator_secret
    volumes:
      - pg_replica2_data:/var/lib/postgresql/data
      - ./patroni/replica.yml:/etc/patroni/config.yml
    ports:
      - "5434:5432"
      - "8010:8008"
    depends_on: [pg-primary]

  # ─────────────────────────────────────────────────────────────
  # HAProxy — write to primary, reads to replicas
  # ─────────────────────────────────────────────────────────────
  haproxy:
    image: haproxy:2.9
    container_name: haproxy
    networks:
      patroni-net:
        ipv4_address: 172.20.0.30
    volumes:
      - ./haproxy/haproxy.cfg:/usr/local/etc/haproxy/haproxy.cfg:ro
    ports:
      - "5000:5000"    # write endpoint → primary only
      - "5001:5001"    # read endpoint → any replica
      - "7000:7000"    # stats dashboard
    depends_on: [pg-primary, pg-replica1, pg-replica2]

  prometheus:
    image: prom/prometheus:latest
    container_name: prometheus
    networks: [patroni-net]
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - prometheus_data:/prometheus
    ports:
      - "9090:9090"

  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    networks: [patroni-net]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
    volumes:
      - grafana_data:/var/lib/grafana
    ports:
      - "3000:3000"
```

### 4.3 Patroni Config Files

**`week3/docker/patroni/primary.yml`:**

```yaml
scope: ddia-cluster
namespace: /service/
name: pg-primary

restapi:
  listen: 0.0.0.0:8008
  connect_address: 172.20.0.20:8008

etcd3:
  hosts: 172.20.0.10:2379,172.20.0.11:2379,172.20.0.12:2379

bootstrap:
  dcs:
    ttl: 30
    loop_wait: 10
    retry_timeout: 10
    maximum_lag_on_failover: 10485760   # 10MB max lag for promotion candidate
    synchronous_mode: false              # async replication (change to true for sync)
    postgresql:
      use_pg_rewind: true
      use_slots: true
      parameters:
        wal_level: logical
        hot_standby: 'on'
        wal_keep_size: 1GB
        max_wal_senders: 10
        max_replication_slots: 10
        synchronous_commit: 'on'
        shared_buffers: 2GB
        effective_cache_size: 6GB
        work_mem: 64MB
        maintenance_work_mem: 512MB
        checkpoint_completion_target: 0.9
        wal_buffers: 64MB
        track_io_timing: 'on'
        log_min_duration_statement: 100
        log_checkpoints: 'on'
        log_lock_waits: 'on'

  initdb:
    - encoding: UTF8
    - data-checksums

  pg_hba:
    - host replication replicator 172.20.0.0/24 md5
    - host all all 0.0.0.0/0 md5

postgresql:
  listen: 0.0.0.0:5432
  connect_address: 172.20.0.20:5432
  data_dir: /var/lib/postgresql/data
  authentication:
    replication:
      username: replicator
      password: replicator_secret
    superuser:
      username: postgres
      password: postgres_secret

tags:
  nofailover: false
  noloadbalance: false
  clonefrom: false
  nosync: false
```

**`week3/docker/haproxy/haproxy.cfg`:**

```
global
    maxconn 200

defaults
    log     global
    mode    tcp
    retries 2
    timeout client      30m
    timeout connect     4s
    timeout server      30m
    timeout check       5s

# ─── Write endpoint: primary only ────────────────────────────────
frontend pg_write
    bind *:5000
    default_backend pg_primary_backend

backend pg_primary_backend
    option httpchk GET /primary
    http-check expect status 200
    default-server inter 3s fall 3 rise 2 on-marked-down shutdown-sessions
    server pg-primary  172.20.0.20:5432 maxconn 50 check port 8008
    server pg-replica1 172.20.0.21:5432 maxconn 50 check port 8009 backup
    server pg-replica2 172.20.0.22:5432 maxconn 50 check port 8010 backup

# ─── Read endpoint: any replica ──────────────────────────────────
frontend pg_read
    bind *:5001
    default_backend pg_replica_backend

backend pg_replica_backend
    option httpchk GET /replica
    http-check expect status 200
    balance roundrobin
    default-server inter 3s fall 3 rise 2 on-marked-down shutdown-sessions
    server pg-replica1 172.20.0.21:5432 maxconn 50 check port 8009
    server pg-replica2 172.20.0.22:5432 maxconn 50 check port 8010

# ─── HAProxy stats ───────────────────────────────────────────────
frontend stats
    bind *:7000
    mode http
    stats enable
    stats uri /
    stats refresh 5s
    stats show-legends
```

---

## 5. Infrastructure Topology Diagrams

### 5.1 C4 Container — Patroni HA Cluster

```
┌──────────────────────────────────────────────────────────────────┐
│                 Patroni HA Cluster — Week 3                      │
│                                                                  │
│  Application layer:                                              │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │  Spring Boot 3.5 (Java 25)                                │  │
│  │  Write JDBC URL: jdbc:postgresql://localhost:5000/ddia    │  │
│  │  Read  JDBC URL: jdbc:postgresql://localhost:5001/ddia    │  │
│  └────────────────────┬──────────────────────────────────────┘  │
│                       │                                          │
│  ┌────────────────────▼──────────────────────────────────────┐  │
│  │                  HAProxy :5000 / :5001                    │  │
│  │  /primary health check → routes to leader only            │  │
│  │  /replica health check → routes to hot standby            │  │
│  └──────┬───────────────────────────┬──────────────────────┘    │
│         │ writes only               │ reads (round-robin)       │
│  ┌──────▼──────────┐  ┌────────────▼─────┐  ┌────────────────┐ │
│  │  pg-primary     │  │  pg-replica1     │  │  pg-replica2   │ │
│  │  Patroni leader │  │  Patroni hot     │  │  Patroni hot   │ │
│  │  :5432 :8008    │  │  standby :5433   │  │  standby :5434 │ │
│  │  WAL sender ──────▶│  WAL receiver    │  │  WAL receiver  │ │
│  └──────┬──────────┘  └──────────────────┘  └────────────────┘ │
│         │                                                        │
│  ┌──────▼─────────────────────────────────────────────────────┐ │
│  │  etcd cluster (3 nodes: .10, .11, .12)                    │ │
│  │  Raft leader election · leader key TTL=30s                 │ │
│  │  Patroni polls every 10s (loop_wait)                       │ │
│  │  Quorum: 2 of 3 nodes must agree                           │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  Ports exposed to host:                                          │
│  5000 → HAProxy write    5001 → HAProxy read                    │
│  5432 → PG primary direct (bypass HAProxy for lab observation)  │
│  2379 → etcd1 client     7000 → HAProxy stats                  │
│  8008/8009/8010 → Patroni REST APIs                             │
└──────────────────────────────────────────────────────────────────┘
```

### 5.2 Failover Timeline

```
┌─────────────────────────────────────────────────────────────────┐
│                  Patroni Failover Timeline                      │
│                                                                 │
│  T+0s:  Primary container killed (docker stop pg-primary)       │
│  T+0s:  Primary stops sending heartbeats to etcd                │
│  T+10s: etcd leader key TTL not renewed (loop_wait=10s)         │
│  T+30s: Leader key EXPIRES in etcd (TTL=30s)                   │
│         (Can be shorter with lower TTL — trade: more flapping)  │
│  T+31s: Replica Patroni agents detect missing key               │
│  T+32s: pg-replica1 wins election (highest LSN wins)            │
│  T+33s: pg_promote() called on replica1                         │
│  T+34s: PostgreSQL promotes: /var/lib/postgresql/data/standby   │
│          .signal file removed → replica becomes R/W             │
│  T+35s: Patroni writes new leader key with replica1 name        │
│  T+36s: HAProxy /primary check on replica1 returns 200          │
│  T+37s: HAProxy routes writes to replica1                       │
│  T+38s: pg-replica2 reattaches to new primary (streaming)       │
│                                                                 │
│  Total failover window: ~30–40 seconds                          │
│  Data loss: 0 (with synchronous_mode or acks=all at app layer)  │
│                                                                 │
│  OBSERVE:                                                        │
│  patronictl -c /etc/patroni/config.yml list                     │
│  watch -n1 'curl -s http://localhost:8008/patroni | python3     │
│    -m json.tool | grep -E "role|state|lag"'                     │
└─────────────────────────────────────────────────────────────────┘
```

---

## 6. Practice Labs

### Lab 3.1 — Replication Lag Observation (Day 1 — Jun 1)

```bash
# ① Start the Patroni cluster
cd C:\ddia-study\week3\docker
docker compose up -d

# Wait for cluster to initialize (60-90 seconds)
docker exec -it pg-primary patronictl -c /etc/patroni/config.yml list

# Expected output:
# + Cluster: ddia-cluster (xxxxxxxx) +----+-----------+
# | Member      | Host          | Role   | State   | TL | Lag in MB |
# +-------------+---------------+--------+---------+----+-----------+
# | pg-primary  | 172.20.0.20:5432 | Leader | running | 1  |           |
# | pg-replica1 | 172.20.0.21:5432 | Replica| running | 1  |        0  |
# | pg-replica2 | 172.20.0.22:5432 | Replica| running | 1  |        0  |
```

```sql
-- ② Connect to primary and observe replication status
docker exec -it pg-primary psql -U postgres -d postgres

SELECT
    application_name,
    client_addr,
    state,
    sent_lsn,
    write_lsn,
    flush_lsn,
    replay_lsn,
    pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS lag_bytes,
    sync_state
FROM pg_stat_replication;

-- ③ Generate load and observe lag in real time
-- Terminal 2: run pgbench against primary (port 5000 via HAProxy)
docker exec -it pg-primary pgbench -U postgres -d postgres \
  -h 172.20.0.30 -p 5000 \
  -c 100 -j 4 -T 120 -r

-- Terminal 1: watch lag live (refresh every 2s)
\watch 2
SELECT
    application_name,
    pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)/1024 AS lag_kb,
    extract(epoch from replay_lag) AS replay_lag_seconds
FROM pg_stat_replication;

-- Record: max lag during peak load, recovery time after load stops
```

### Lab 3.2 — Patroni Switchover (Day 2 — Jun 3)

```bash
# ① Manual switchover — graceful, 0 data loss
docker exec -it pg-primary \
  patronictl -c /etc/patroni/config.yml \
  switchover ddia-cluster \
  --master pg-primary \
  --candidate pg-replica1 \
  --force

# Observe: pg-replica1 becomes Leader, pg-primary becomes Replica
docker exec -it pg-primary \
  patronictl -c /etc/patroni/config.yml list

# ② Verify no data loss during switchover
# Before switchover — get last LSN
docker exec -it pg-primary psql -U postgres \
  -c "SELECT pg_current_wal_lsn() AS pre_switchover_lsn;"

# After switchover — query from new primary
docker exec -it pg-replica1 psql -U postgres \
  -c "SELECT pg_current_wal_lsn() AS post_switchover_lsn;"

# Both LSNs should be the same or new primary slightly ahead
# 0 bytes difference = 0 data loss ✅

# ③ Simulate primary crash (hard — no graceful shutdown)
docker stop pg-primary   # abrupt kill

# Watch failover happen
watch -n2 'curl -s http://localhost:8009/patroni 2>/dev/null | python3 -m json.tool'

# Time how long until new leader elected
# Record elapsed seconds in results file

# ④ Restart old primary — it should rejoin as replica
docker start pg-primary

# Observe pg_rewind happening (if needed) then streaming resumes
docker exec -it pg-replica1 \
  patronictl -c /etc/patroni/config.yml list
```

### Lab 3.3 — Isolation Levels Demonstration (Day 3 — Jun 5)

```sql
-- Setup: create shared test table
docker exec -it pg-primary psql -U postgres -d postgres

CREATE TABLE iso_test (id INT PRIMARY KEY, value INT);
INSERT INTO iso_test VALUES (1, 100), (2, 200), (3, 300);

-- ① Demonstrate NON-REPEATABLE READ (READ COMMITTED)
-- Session A (open first psql):
BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SELECT value FROM iso_test WHERE id = 1;  -- sees 100

-- Session B (open second psql): commit an update
BEGIN;
UPDATE iso_test SET value = 999 WHERE id = 1;
COMMIT;

-- Session A: same query — different result!
SELECT value FROM iso_test WHERE id = 1;  -- sees 999 (non-repeatable!)
COMMIT;

-- ② Prevent with REPEATABLE READ
-- Session A:
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
SELECT value FROM iso_test WHERE id = 1;  -- sees 999 (current state)

-- Session B: commit another update
UPDATE iso_test SET value = 777 WHERE id = 1;
COMMIT;

-- Session A: same query — still sees 999 (snapshot taken at BEGIN)
SELECT value FROM iso_test WHERE id = 1;  -- still 999 ✅
COMMIT;

-- ③ Write skew — requires SERIALIZABLE to prevent
-- Classic: "at least one doctor must be on call"
CREATE TABLE doctors (id INT PRIMARY KEY, name VARCHAR, on_call BOOLEAN);
INSERT INTO doctors VALUES (1, 'Dr. Smith', true), (2, 'Dr. Jones', true);

-- Session A (READ COMMITTED or REPEATABLE READ):
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM doctors WHERE on_call = true;  -- sees 2
-- Decides: safe to go off-call
UPDATE doctors SET on_call = false WHERE id = 1;

-- Session B simultaneously:
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM doctors WHERE on_call = true;  -- sees 2
UPDATE doctors SET on_call = false WHERE id = 2;
COMMIT;

-- Session A commits:
COMMIT;

-- Result: BOTH doctors off-call! Write skew occurred!
SELECT * FROM doctors;

-- Fix: use SERIALIZABLE
-- Session A: SET TRANSACTION ISOLATION LEVEL SERIALIZABLE
-- One of the sessions will get: ERROR: could not serialize access
-- due to concurrent update
```

### Lab 3.4 — SELECT FOR UPDATE SKIP LOCKED Queue

```sql
-- Demonstrate queue processing with SKIP LOCKED
CREATE TABLE lab.task_queue (
    task_id BIGSERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    worker_id INT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Insert 1000 tasks
INSERT INTO lab.task_queue (payload)
SELECT jsonb_build_object('task_num', i, 'data', md5(random()::text))
FROM generate_series(1, 1000) i;

-- Simulate 3 concurrent workers
-- Open 3 psql sessions, run this in each:
BEGIN;
WITH claimed AS (
    SELECT task_id FROM lab.task_queue
    WHERE status = 'PENDING'
    ORDER BY task_id
    LIMIT 10
    FOR UPDATE SKIP LOCKED
)
UPDATE lab.task_queue
SET status = 'PROCESSING', worker_id = pg_backend_pid()
WHERE task_id IN (SELECT task_id FROM claimed)
RETURNING task_id, worker_id;

-- Each session gets non-overlapping batches of 10 tasks
-- pg_backend_pid() identifies which worker claimed each task

-- Verify no overlap:
SELECT worker_id, count(*) FROM lab.task_queue
WHERE status = 'PROCESSING'
GROUP BY worker_id;
```

---

## 7. Spring Boot Integration

### 7.1 Dual DataSource — Primary Write, Replica Read

```java
// DataSourceConfig.java
@Configuration
public class DataSourceConfig {

    @Bean
    @Primary
    @ConfigurationProperties("spring.datasource.write")
    public DataSource writeDataSource() {
        return DataSourceBuilder.create().build();
    }

    @Bean
    @ConfigurationProperties("spring.datasource.read")
    public DataSource readDataSource() {
        return DataSourceBuilder.create().build();
    }

    // Route @Transactional(readOnly=true) to replica automatically
    @Bean
    public DataSource routingDataSource(
            @Qualifier("writeDataSource") DataSource write,
            @Qualifier("readDataSource") DataSource read) {

        AbstractRoutingDataSource routing = new AbstractRoutingDataSource() {
            @Override
            protected Object determineCurrentLookupKey() {
                return TransactionSynchronizationManager.isCurrentTransactionReadOnly()
                    ? "READ" : "WRITE";
            }
        };

        routing.setTargetDataSources(Map.of("WRITE", write, "READ", read));
        routing.setDefaultTargetDataSource(write);
        return routing;
    }
}
```

```yaml
# application.yml
spring:
  datasource:
    write:
      url: jdbc:postgresql://localhost:5000/ddia  # HAProxy → primary
      username: ddia
      password: ddia_secret
      hikari:
        pool-name: write-pool
        maximum-pool-size: 30
    read:
      url: jdbc:postgresql://localhost:5001/ddia   # HAProxy → replicas
      username: ddia
      password: ddia_secret
      hikari:
        pool-name: read-pool
        maximum-pool-size: 50
```

### 7.2 Observing Replication Lag from Service

```java
@Service
@Slf4j
public class ReplicationMonitor {

    @Autowired
    @Qualifier("writeDataSource")
    private DataSource primaryDs;

    @Scheduled(fixedRate = 5_000)
    public void checkReplicationLag() {
        String sql = """
            SELECT
                application_name,
                COALESCE(
                    pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) / 1024,
                    0
                ) AS lag_kb,
                COALESCE(
                    EXTRACT(EPOCH FROM replay_lag),
                    0
                ) AS lag_seconds
            FROM pg_stat_replication
            ORDER BY lag_kb DESC
            """;

        try (var conn = primaryDs.getConnection();
             var stmt = conn.prepareStatement(sql);
             var rs = stmt.executeQuery()) {

            while (rs.next()) {
                String replica = rs.getString("application_name");
                long lagKb = rs.getLong("lag_kb");
                double lagSec = rs.getDouble("lag_seconds");

                log.info("Replica {} lag: {} KB / {} sec", replica, lagKb, lagSec);

                if (lagSec > 3.0) {
                    log.warn("ALERT: Replica {} lag exceeds 3s SLO: {}s",
                        replica, lagSec);
                }
            }
        } catch (Exception e) {
            log.error("Failed to check replication lag", e);
        }
    }
}
```

---

## 8. Key Tradeoffs

**Synchronous vs asynchronous replication.** `synchronous_standby_names` in Patroni makes replica1 synchronous — zero data loss on failover, but every write waits for replica ACK. Network RTT between primary and replica adds directly to write latency. For Capstone 1 (financial ledger): synchronous is mandatory. For Capstone 2 (ride location updates): async is fine — stale location by 500ms is acceptable.

**Patroni TTL vs failover speed.** Shorter TTL = faster failover. Lower TTL = more etcd chatter and false positives (network hiccup triggers unnecessary failover). Default TTL=30s is conservative. For 99.95% availability, you have 4.38 hours of downtime/year — 30s per failover means you can fail over 525 times/year within budget.

**HAProxy health check vs split-brain.** HAProxy's `/primary` check prevents dual-write: only the node Patroni declares as leader returns 200 on `/primary`. Even if a misconfigured application bypasses HAProxy, the Patroni agent won't promote a replica while the leader key is held.

**Replication slots vs WAL accumulation.** Slots prevent WAL from being deleted until the replica consumes it. If a replica disconnects for a long time, WAL accumulates indefinitely — disk fills up — primary crashes. Set `max_slot_wal_keep_size = 10GB` in PostgreSQL 13+ to cap slot WAL retention. Monitor `pg_replication_slots.pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))` in Grafana.

---

## 9. Week 3 Self-Assessment

1. Draw the Patroni failover sequence from primary crash to new leader accepting writes. Label each step with its approximate time and which system (etcd, Patroni, PostgreSQL, HAProxy) is responsible.

2. Your HAProxy shows 5000 port routing to pg-replica1 (which just became primary after failover). pg-replica2 is still listed in the backend but returns 500 on the `/replica` health check. Why, and what does Patroni do automatically?

3. The etcd cluster loses quorum (2 of 3 nodes die). What happens to the PostgreSQL primary? Does it continue accepting writes? Why?

4. You have `synchronous_mode: true` in Patroni and one synchronous replica. The replica is killed. What happens to write availability on the primary? How do you recover?

5. Demonstrate the write skew scenario for a financial ledger: two transactions simultaneously check that a transfer is safe, both approve, combined result is an overdraft. Write the SQL. What isolation level prevents this?

6. Your replication lag monitor shows replica1 at 4.2 seconds lag during peak pgbench load. What are the three most likely causes? How do you diagnose each?

---

## 10. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.5 pp.152–192 | Full replication chapter — leader-follower, multi-leader, leaderless |
| Ch.5 pp.161–167 | Replication lag problems — read-your-writes, monotonic reads |
| Ch.7 pp.233–266 | Isolation levels, write skew, SSI |
| Ch.9 pp.321–373 | Consistency and consensus — Raft, linearizability, 2PC |

### Deep-Dive Resources

- **Patroni Documentation** — patroni.readthedocs.io — bootstrap config, REST API endpoints, patronictl reference
- **"Patroni: A Template for PostgreSQL HA"** — Zalando Engineering blog — the origin story and design decisions
- **"etcd3 Gateway"** — etcd.io/docs — Raft internals, quorum, election process
- **"Understanding Write Skew"** — PostgreSQL wiki — with examples using SSI
- **"The Internals of PostgreSQL Chapter 9"** — Hironobu Suzuki — Buffer manager + WAL during replication
- **CMU 15-445 Lecture 20** — Database Logging Schemes — WAL, ARIES recovery algorithm
- **"PostgreSQL Replication"** — Hans-Jürgen Schönig (book) — comprehensive streaming replication reference

### Next Week Preview

Week 4 covers **Partitioning** (DDIA Ch.6): range and hash partitioning, partition pruning verification in EXPLAIN, hot-spot avoidance, and the **VACUUM deep dive** — tuning `autovacuum_vacuum_scale_factor`, observing bloat with `pgstattuple`, and the Phase 1 benchmark sprint targeting 20K TPS writes + 80K QPS reads.
