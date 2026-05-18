# Capstone 4 — Real-Time Collaborative Document Platform

> **Week 12 | Aug 15–19 | Target: 10K concurrent editors / convergence < 500ms / document history full-replay**
> **Replaces IoT capstone — applies every DDIA concept to a different, deeper distributed systems domain**

---

## Table of Contents

1. [Why This Capstone — and Why Not IoT](#1-why-this-capstone)
2. [Why This Is Hard](#2-why-this-is-hard)
3. [Architecture Design](#3-architecture-design)
4. [C4 Diagrams](#4-c4-diagrams)
5. [CRDT & OT Theory — Conflict-Free Convergence](#5-crdt--ot-theory)
6. [Data Model](#6-data-model)
7. [Infrastructure Setup](#7-infrastructure-setup)
8. [Implementation Guide](#8-implementation-guide)
9. [Document History & Event Sourcing](#9-document-history--event-sourcing)
10. [Kafka Streams — Document State Reducer](#10-kafka-streams--document-state-reducer)
11. [Chaos Engineering Scenarios](#11-chaos-engineering-scenarios)
12. [Benchmark Targets & Validation](#12-benchmark-targets--validation)
13. [Key Tradeoffs](#13-key-tradeoffs)
14. [Self-Assessment](#14-self-assessment)
15. [Deliverables Checklist](#15-deliverables-checklist)
16. [Further Reading & External References](#16-further-reading--external-references)

---

## 1. Why This Capstone

Real-Time Collaborative Editing (Google Docs-style) is one of the hardest distributed systems problems in consumer software. Unlike IoT (simple ingest pipeline), collaborative editing requires:

```
┌──────────────────────────────────────────────────────────────────┐
│         Capstone 4 → DDIA Chapter Coverage                      │
│                                                                  │
│  Ch.1  Reliability:    system must work when editor goes        │
│                        offline and reconnects                   │
│  Ch.4  Encoding:       Avro for operation events · schema evol  │
│  Ch.5  Replication:    Patroni HA · document state replicated   │
│  Ch.7  Transactions:   optimistic versioning · OT serialises ops │
│  Ch.8  Dist Problems:  network partition during collaboration    │
│  Ch.9  Consistency:    linearisable op apply via Kafka log       │
│  Ch.11 Streams:        Kafka Streams reduces op log → state      │
│  Phase 4 CDC:          Debezium streams ops for analytics        │
│                                                                  │
│  Additionally applies: event sourcing (document = replay of ops)│
│  CRDT theory (Ch.9 "convergent CRDTs") made concrete           │
│  WebSocket push at scale (50K connections — real constraint)    │
│                                                                  │
│  IoT would be: MQTT → Kafka → ClickHouse.                       │
│  Collaborative editing is: concurrent writes with conflict       │
│  resolution, event sourcing, presence awareness, offline merge. │
│  The distributed systems depth is 10× greater.                  │
└──────────────────────────────────────────────────────────────────┘
```

---

## 2. Why This Is Hard

```
┌──────────────────────────────────────────────────────────────────┐
│          Collaborative Editing — Core Challenges                 │
│                                                                  │
│  CHALLENGE 1: Concurrent edits must converge deterministically  │
│                                                                  │
│  Document: "Hello World"                                         │
│  Alice (offline): Insert("!", pos=11) → "Hello World!"          │
│  Bob   (offline): Insert("Cruel ", pos=6) → "Hello Cruel World" │
│                                                                  │
│  Without OT: "Hello Cruel!" (WRONG — position 11 shifted)       │
│  With OT:    Alice's op transformed: pos=11+6=17               │
│              Result: "Hello Cruel World!" ✅ (deterministic)     │
│                                                                  │
│  CHALLENGE 2: 10K concurrent editors × ops/sec = high fan-out   │
│  Each editor's op must be broadcast to ALL other editors        │
│  on the same document                                           │
│  → Kafka per-document topic · WebSocket STOMP subscription      │
│  → Redis pub/sub as horizontal WebSocket backplane              │
│                                                                  │
│  CHALLENGE 3: Document history = event-sourced audit trail      │
│  Every keystroke is an event in document_ops table              │
│  Document state = replay of all ops from version 0             │
│  → Same pattern as Capstone 1 ledger_entries (append-only)      │
│                                                                  │
│  CHALLENGE 4: Real-time presence < 200ms                        │
│  10K editors — each sees others' cursors within 200ms          │
│  → Redis pub/sub per-document channel · TTL=5s (ephemeral)      │
│  → WebSocket pushes cursor updates, NOT persisted               │
│                                                                  │
│  CHALLENGE 5: Offline editing + reconnect merge                 │
│  User edits 200 chars offline (airplane mode)                   │
│  On reconnect: sends batch with known base_version             │
│  Server: fetches ops since base_version → transforms batch       │
│  User view: fast-forwards to current state                      │
└──────────────────────────────────────────────────────────────────┘
```

---

## 3. Architecture Design

### 3.1 System Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│         Real-Time Collaborative Document Platform                │
│                                                                  │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │  Browser Editors (10K concurrent)                        │  │
│  │  WebSocket STOMP client (/doc/{id}/op · /doc/{id}/cursor) │  │
│  └────────────────────────┬──────────────────────────────────┘  │
│                           │  Nginx sticky sessions              │
│  ┌────────────────────────▼──────────────────────────────────┐  │
│  │  WebSocket Gateway :8090                                  │  │
│  │  Spring WebSocket + STOMP · 50K connection capacity       │  │
│  └──────┬──────────────────────────────────────┬─────────────┘  │
│         │ apply ops                             │ broadcast      │
│  ┌──────▼─────────────┐               ┌────────▼────────────┐   │
│  │  DocumentSvc :8081 │               │  PresenceSvc :8082  │   │
│  │  OT engine         │               │  Cursors · online   │   │
│  │  Version mgmt      │               │  Redis pub/sub      │   │
│  │  Snapshot refresh  │               │  TTL=5s per cursor  │   │
│  └──────┬─────────────┘               └────────┬────────────┘   │
│         │ JDBC                                  │ Redis ops       │
│  ┌──────▼─────────────────────────────────────────────────────┐  │
│  │  PostgreSQL HA (Patroni)                                  │  │
│  │  documents · document_ops (event log, RANGE monthly)      │  │
│  │  document_snapshots (every 100 ops)                       │  │
│  │  document_collaborators                                   │  │
│  └──────┬─────────────────────────────────────────────────────┘  │
│         │ WAL → Debezium                                         │
│  ┌──────▼─────────────────────────────────────────────────────┐  │
│  │  Kafka (5 brokers · RF=3 · 48 partitions)                 │  │
│  │  Topic per document: ops.{doc_id}                         │  │
│  │  presence-events · document-snapshots                     │  │
│  └──────┬─────────────────────────────────────────────────────┘  │
│         │                                                        │
│  ┌──────▼─────────────────────────────────────────────────────┐  │
│  │  Kafka Streams (OT Reducer)                               │  │
│  │  Reduces ops.{doc_id} → KTable: doc_id → DocumentState   │  │
│  │  Periodic snapshot materialisation                        │  │
│  └──────┬──────────────┬──────────────────────────────────────┘  │
│         │              │                                         │
│  ┌──────▼───────┐  ┌───▼──────────────┐                         │
│  │  ClickHouse  │  │  Redis :6379     │                         │
│  │  Analytics   │  │  cursor:{doc_id} │                         │
│  │  Edit trends │  │  presence:{user} │                         │
│  └──────────────┘  └──────────────────┘                         │
└──────────────────────────────────────────────────────────────────┘
```

---

## 4. C4 Diagrams

### 4.1 C4 Context Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│  [System Context] Collaborative Document Platform                │
│                                                                  │
│  ┌──────────┐                                                    │
│  │  Editor  │──── WebSocket ops ──▶ ┌──────────────────────┐    │
│  │ (Browser │◀─── sync events  ──── │  Document Platform   │    │
│  │ / Mobile)│                        │  Real-time editing,  │    │
│  └──────────┘                        │  version history,    │    │
│                                      │  presence awareness  │    │
│  ┌──────────┐                        └──────────────────────┘    │
│  │  Viewer  │──── read-only ────────▶                            │
│  │ (Browser)│◀─── document state ────                            │
│  └──────────┘                                                    │
│                                                                  │
│  ┌──────────┐                                                    │
│  │ External │◀─── export (PDF/MD/HTML) ─                         │
│  │ Storage  │                                                    │
│  └──────────┘                                                    │
└──────────────────────────────────────────────────────────────────┘
```

### 4.2 C4 Container Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│  [Containers] Collaborative Document Platform                    │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Nginx :443 (sticky sessions by session cookie)         │    │
│  │  → WebSocket Gateway pool (horizontal scale)            │    │
│  └────────────────────────┬────────────────────────────────┘    │
│                           │                                      │
│  ┌────────────────────────▼────────────────────────────────┐    │
│  │  WebSocket Gateway :8090                                │    │
│  │  Spring WebSocket · STOMP broker relay                  │    │
│  │  @MessageMapping /doc/{id}/op → DocumentSvc             │    │
│  │  @MessageMapping /doc/{id}/cursor → PresenceSvc         │    │
│  │  @SendTo /topic/doc/{id} → all subscribers              │    │
│  └──────────┬─────────────────────────┬────────────────────┘    │
│             │                         │                          │
│  ┌──────────▼─────────────┐  ┌────────▼──────────────────────┐  │
│  │  DocumentSvc :8081     │  │  PresenceSvc :8082            │  │
│  │  OT transform engine   │  │  Redis HSET cursor:{doc_id}   │  │
│  │  Version assignment    │  │  Redis PUBLISH channel:{doc}   │  │
│  │  PostgreSQL write      │  │  TTL 5s per cursor entry       │  │
│  │  Kafka publish         │  └────────────┬──────────────────┘  │
│  └──────────┬─────────────┘              │                      │
│             │ JDBC                        │ Redis :6379          │
│  ┌──────────▼─────────────────────────────────────────────────┐  │
│  │  PostgreSQL HA (Patroni + 2 Replicas)                     │  │
│  │  documents          (metadata, snapshot_text, version)    │  │
│  │  document_ops       (append-only event log, RANGE monthly) │  │
│  │  document_snapshots (every 100 ops, point-in-time)        │  │
│  │  document_collaborators (ACL: VIEWER/EDITOR/ADMIN)        │  │
│  └──────────┬─────────────────────────────────────────────────┘  │
│             │ WAL + Debezium                                     │
│  ┌──────────▼─────────────────────────────────────────────────┐  │
│  │  Kafka (5 brokers · RF=3 · 48 partitions)                 │  │
│  │  ops.{doc_id}       (per-document op log)                  │  │
│  │  document-snapshots (compacted · KTable source)            │  │
│  │  presence-events    (ephemeral, 1min retention)            │  │
│  └──────────┬──────────────────────────────────────────────────┘  │
│             │                                                     │
│  ┌──────────▼──────────┐   ┌──────────────────────────────────┐  │
│  │  Kafka Streams      │   │  ClickHouse :8123                │  │
│  │  OT Reducer         │   │  edit sessions, word trends      │  │
│  │  KTable: doc→state  │   │  collab graph, < 2s query        │  │
│  └─────────────────────┘   └──────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### 4.3 C4 Component — DocumentSvc OT Engine

```
┌──────────────────────────────────────────────────────────────────┐
│  [Component] DocumentSvc — OT Engine Internals                   │
│                                                                  │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │  WebSocket message handler                                │  │
│  │  @MessageMapping /doc/{docId}/op                          │  │
│  └───────────────────────────┬───────────────────────────────┘  │
│                              │ ClientOperation (op + base_ver)  │
│  ┌───────────────────────────▼───────────────────────────────┐  │
│  │  OT Transform Engine                                      │  │
│  │                                                           │  │
│  │  1. Load document (current_version from documents table)  │  │
│  │  2. Fetch missed ops: document_ops WHERE server_version   │  │
│  │     BETWEEN client.base_version+1 AND current_version     │  │
│  │  3. foreach missedOp: transform(clientOp, missedOp)       │  │
│  │     INSERT vs INSERT: shift position right if needed      │  │
│  │     INSERT vs DELETE: shift position left if needed       │  │
│  │     DELETE vs INSERT: expand length if needed             │  │
│  │     DELETE vs DELETE: shrink length / skip if consumed    │  │
│  │  4. Assign server_version = current_version + 1          │  │
│  └───────────────────────────┬───────────────────────────────┘  │
│                              │ transformed op                   │
│  ┌───────────────────────────▼───────────────────────────────┐  │
│  │  @Transactional write (atomic: doc + op + outbox)        │  │
│  │                                                           │  │
│  │  UPDATE documents SET current_version = N+1,             │  │
│  │    snapshot_text = apply_op(snapshot_text, op)           │  │
│  │  INSERT document_ops (op, server_version=N+1)            │  │
│  │  INSERT outbox_events (for analytics CDC)                 │  │
│  │                                                           │  │
│  │  Every 100 ops:                                           │  │
│  │  INSERT document_snapshots (full content, version=N+1)   │  │
│  └───────────────────────────┬───────────────────────────────┘  │
│                              │ broadcast                        │
│  ┌───────────────────────────▼───────────────────────────────┐  │
│  │  Dual broadcast:                                          │  │
│  │  1. WebSocket: @SendTo /topic/doc/{docId}                 │  │
│  │     → all WebSocket subscribers (real-time, skip Kafka)   │  │
│  │  2. Kafka: ops.{docId} topic                              │  │
│  │     → Streams reducer, analytics, replay                  │  │
│  └───────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

---

## 5. CRDT & OT Theory

### 5.1 Operational Transform — The Core Problem

```
┌──────────────────────────────────────────────────────────────────┐
│              Why Naive Position-Based Editing Fails              │
│                                                                  │
│  Server state: "Hello World"  (12 chars, 0-indexed)              │
│                  0123456789AB                                     │
│                                                                  │
│  Concurrent ops (both users offline):                            │
│                                                                  │
│  Alice: Insert("!", position=11) → "Hello World!"               │
│  Bob:   Insert("Cruel ", position=6) → "Hello Cruel World"      │
│                                                                  │
│  Server applies Bob first (arrived first):                       │
│  After Bob: "Hello Cruel World"  (18 chars)                      │
│              012345678901234567                                   │
│                                                                  │
│  Alice's op arrives: Insert("!", position=11)                    │
│  Without OT: inserts at position 11 → "Hello Cruel!"  ❌        │
│              (position 11 is now "r" in "Cruel", not end)       │
│                                                                  │
│  With OT: Transform Alice's op against Bob's op                  │
│  Rule: Bob inserted 6 chars BEFORE Alice's position 11          │
│  → Alice's new position = 11 + 6 = 17                           │
│  After OT: "Hello Cruel World!" ✅                               │
│                                                                  │
│  OT Properties required:                                         │
│  1. Convergence: all editors reach same final state             │
│  2. Causality: op A → op B means B is applied after A           │
│  3. Intention preservation: op achieves author's intent         │
└──────────────────────────────────────────────────────────────────┘
```

### 5.2 Transform Rules — Full Matrix

```
┌──────────────────────────────────────────────────────────────────┐
│              OT Transform Matrix                                 │
│                                                                  │
│  transform(clientOp, serverOp) → transformed clientOp            │
│                                                                  │
│  Client=INSERT vs Server=INSERT:                                 │
│    if serverOp.pos <= clientOp.pos:                              │
│      clientOp.pos += serverOp.text.length    (shift right)      │
│    else: no change                                               │
│                                                                  │
│  Client=INSERT vs Server=DELETE:                                 │
│    if serverOp.pos + serverOp.len <= clientOp.pos:              │
│      clientOp.pos -= serverOp.len            (shift left)       │
│    elif serverOp.pos < clientOp.pos:                             │
│      clientOp.pos = serverOp.pos             (clamp)            │
│    else: no change                                               │
│                                                                  │
│  Client=DELETE vs Server=INSERT:                                 │
│    if serverOp.pos <= clientOp.pos:                              │
│      clientOp.pos += serverOp.text.length                        │
│    elif serverOp.pos < clientOp.pos + clientOp.len:             │
│      clientOp.len += serverOp.text.length   (expand range)      │
│                                                                  │
│  Client=DELETE vs Server=DELETE:                                 │
│    Complex: overlapping deletes require                          │
│    range intersection arithmetic to avoid double-delete          │
│                                                                  │
│  Server-OT approach (used here):                                 │
│  Kafka log provides TOTAL ORDER for all ops                      │
│  Server applies in Kafka order → single authoritative history   │
│  Clients only need to transform against ops they haven't seen   │
│  → Much simpler than peer-to-peer OT (no diamond problem)        │
└──────────────────────────────────────────────────────────────────┘
```

### 5.3 CRDT Alternative — Why We Chose Server-OT

```
┌──────────────────────────────────────────────────────────────────┐
│              CRDT vs Server-OT Decision                          │
│                                                                  │
│  CRDT (e.g., RGA, LSEQ, Y.js):                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Each character has a globally unique ID                   │ │
│  │  Positions defined by ID ordering, not integer positions   │ │
│  │  Peers can merge without a server (true P2P)               │ │
│  │  No transform rules needed                                 │ │
│  │                                                            │ │
│  │  Cons: larger message size (IDs per character)             │ │
│  │        complex GC (dead nodes in the tree)                 │ │
│  │        harder to implement correctly (Y.js took years)     │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  Server-OT (chosen):                                             │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  Kafka log = total order for all ops per document          │ │
│  │  Server is the single source of truth for ordering         │ │
│  │  Transform rules are well-understood (Google Docs-style)   │ │
│  │  Integer positions (compact messages)                      │ │
│  │                                                            │ │
│  │  Cons: requires server round-trip (no true offline-first)  │ │
│  │        batches on reconnect need full transform            │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  Decision: Server-OT because:                                    │
│  1. Simpler to implement correctly in a week                     │
│  2. Kafka log already provides total order (no extra work)       │
│  3. Server is always available in our setup (Patroni HA)         │
└──────────────────────────────────────────────────────────────────┘
```

---

## 6. Data Model

```sql
-- ── DOCUMENTS ──────────────────────────────────────────────────────────
CREATE TABLE documents (
    doc_id           UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    title            VARCHAR(500)  NOT NULL DEFAULT 'Untitled',
    owner_id         UUID         NOT NULL,
    current_version  BIGINT       NOT NULL DEFAULT 0,
    snapshot_text    TEXT,                     -- materialised latest content
    snapshot_version BIGINT       NOT NULL DEFAULT 0,
    doc_type         VARCHAR(20)  NOT NULL DEFAULT 'TEXT',  -- TEXT, CODE, MARKDOWN
    permissions      JSONB        NOT NULL DEFAULT '{"public": false}',
    word_count       INT          NOT NULL DEFAULT 0,
    char_count       INT          NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- Autovacuum: documents is updated on every op (version++)
ALTER TABLE documents SET (
    autovacuum_vacuum_scale_factor  = 0.01,
    autovacuum_analyze_scale_factor = 0.005
);

-- ── DOCUMENT OPERATIONS (append-only event log) ────────────────────────
-- Same pattern as Capstone 1 ledger_entries: RANGE partition, BRIN index
CREATE TABLE document_ops (
    op_id            UUID         NOT NULL DEFAULT gen_random_uuid(),
    doc_id           UUID         NOT NULL,
    user_id          UUID         NOT NULL,
    session_id       UUID         NOT NULL,
    op_type          VARCHAR(10)  NOT NULL CHECK (op_type IN ('ins','del','fmt','ret')),
    position         INT          NOT NULL CHECK (position >= 0),
    content          TEXT,                     -- for INSERT ops
    length           INT,                      -- for DELETE/RETAIN ops
    attributes       JSONB,                    -- for FORMAT ops: {bold, italic, ...}
    server_version   BIGINT       NOT NULL,    -- assigned by server (monotonic)
    client_version   BIGINT       NOT NULL,    -- client's known version at time of op
    op_id_idempotent UUID         NOT NULL UNIQUE,  -- client-generated UUID (idempotency)
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (op_id, created_at)
) PARTITION BY RANGE (created_at);

-- Monthly partitions (append-only → fillfactor=100, BRIN on created_at)
CREATE TABLE document_ops_2025_08
    PARTITION OF document_ops
    FOR VALUES FROM ('2025-08-01') TO ('2025-09-01')
    WITH (fillfactor = 100);

CREATE TABLE document_ops_2025_09
    PARTITION OF document_ops
    FOR VALUES FROM ('2025-09-01') TO ('2025-10-01')
    WITH (fillfactor = 100);

-- BRIN index: chronological appends → excellent BRIN selectivity
CREATE INDEX idx_doc_ops_2025_08_brin
    ON document_ops_2025_08 USING BRIN (created_at)
    WITH (pages_per_range = 32);

CREATE INDEX idx_doc_ops_2025_09_brin
    ON document_ops_2025_09 USING BRIN (created_at)
    WITH (pages_per_range = 32);

-- B-Tree for per-document version-order replay
CREATE INDEX idx_doc_ops_doc_version
    ON document_ops(doc_id, server_version);

-- ── PERIODIC SNAPSHOTS (avoid full replay from version 0) ─────────────
CREATE TABLE document_snapshots (
    snapshot_id      UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    doc_id           UUID         NOT NULL,
    snapshot_version BIGINT       NOT NULL,
    content          TEXT         NOT NULL,
    word_count       INT          NOT NULL DEFAULT 0,
    char_count       INT          NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (doc_id, snapshot_version)
);

-- ── COLLABORATORS (ACL) ────────────────────────────────────────────────
CREATE TABLE document_collaborators (
    doc_id           UUID         NOT NULL REFERENCES documents(doc_id),
    user_id          UUID         NOT NULL,
    role             VARCHAR(20)  NOT NULL DEFAULT 'EDITOR'
                                  CHECK (role IN ('VIEWER','EDITOR','ADMIN')),
    invited_by       UUID,
    added_at         TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (doc_id, user_id)
);

-- ── OUTBOX (for analytics CDC) ─────────────────────────────────────────
CREATE TABLE outbox_events (
    event_id         UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type   VARCHAR(50)  NOT NULL,
    aggregate_id     UUID         NOT NULL,
    event_type       VARCHAR(100) NOT NULL,
    payload          JSONB        NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- ── CLICKHOUSE: edit session analytics ────────────────────────────────
-- (in ClickHouse, not PostgreSQL)
-- CREATE TABLE document_edit_sessions (
--     session_id String, doc_id String, user_id String,
--     op_count UInt64, char_inserted UInt64, char_deleted UInt64,
--     session_start DateTime64, session_end DateTime64,
--     doc_title String
-- ) ENGINE = MergeTree()
-- PARTITION BY toYYYYMM(session_start)
-- ORDER BY (doc_id, session_start);
```

---

## 7. Infrastructure Setup

### 7.1 Directory Setup

```powershell
mkdir C:\ddia-study\capstone4\docker
mkdir C:\ddia-study\capstone4\docker\patroni
mkdir C:\ddia-study\capstone4\docker\haproxy
mkdir C:\ddia-study\capstone4\docker\init-scripts
mkdir C:\ddia-study\capstone4\docker\prometheus
mkdir C:\ddia-study\capstone4\results
mkdir C:\ddia-study\capstone4\scripts
mkdir C:\ddia-study\capstone4\src
```

### 7.2 Docker Compose

**`C:\ddia-study\capstone4\docker\docker-compose.yml`:**

```yaml
version: '3.9'

networks:
  collab-net:
    driver: bridge

volumes:
  pg_primary_data: pg_replica1_data:
  etcd1_data: etcd2_data: etcd3_data:
  kafka1_data: kafka2_data: kafka3_data: kafka4_data: kafka5_data:
  clickhouse_data: grafana_data: prometheus_data:

x-kafka-common: &kafka-common
  image: confluentinc/cp-kafka:7.6.0
  networks: [collab-net]
  deploy:
    resources:
      limits:
        memory: 3G

services:

  # ─── etcd cluster ──────────────────────────────────────────────
  etcd1:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: c4-etcd1
    networks: [collab-net]
    environment:
      ETCD_NAME: etcd1
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd1:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd1:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_TOKEN: c4-etcd
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes: [etcd1_data:/etcd-data]
  etcd2:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: c4-etcd2
    networks: [collab-net]
    environment:
      ETCD_NAME: etcd2
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd2:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd2:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_TOKEN: c4-etcd
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes: [etcd2_data:/etcd-data]
  etcd3:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: c4-etcd3
    networks: [collab-net]
    environment:
      ETCD_NAME: etcd3
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd3:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd3:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_TOKEN: c4-etcd
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes: [etcd3_data:/etcd-data]

  # ─── Patroni PostgreSQL ─────────────────────────────────────────
  pg-primary:
    image: patroni/patroni:3.3.0
    container_name: c4-pg-primary
    networks: [collab-net]
    environment:
      PATRONI_NAME: pg-primary
      PATRONI_POSTGRESQL_CONNECT_ADDRESS: pg-primary:5432
      PATRONI_RESTAPI_CONNECT_ADDRESS: pg-primary:8008
      PATRONI_ETCD3_HOSTS: "etcd1:2379,etcd2:2379,etcd3:2379"
      PATRONI_POSTGRESQL_DATA_DIR: /var/lib/postgresql/data
      PATRONI_SUPERUSER_USERNAME: ddia
      PATRONI_SUPERUSER_PASSWORD: ddia_secret
      PATRONI_REPLICATION_USERNAME: replicator
      PATRONI_REPLICATION_PASSWORD: replicator_secret
    volumes:
      - pg_primary_data:/var/lib/postgresql/data
      - ./patroni/primary.yml:/etc/patroni/config.yml
      - ./init-scripts:/docker-entrypoint-initdb.d
    ports: ["5432:5432","8008:8008"]
    depends_on: [etcd1, etcd2, etcd3]
    deploy: { resources: { limits: { memory: 6G } } }

  pg-replica1:
    image: patroni/patroni:3.3.0
    container_name: c4-pg-replica1
    networks: [collab-net]
    environment:
      PATRONI_NAME: pg-replica1
      PATRONI_POSTGRESQL_CONNECT_ADDRESS: pg-replica1:5432
      PATRONI_RESTAPI_CONNECT_ADDRESS: pg-replica1:8008
      PATRONI_ETCD3_HOSTS: "etcd1:2379,etcd2:2379,etcd3:2379"
      PATRONI_POSTGRESQL_DATA_DIR: /var/lib/postgresql/data
      PATRONI_SUPERUSER_USERNAME: ddia
      PATRONI_SUPERUSER_PASSWORD: ddia_secret
      PATRONI_REPLICATION_USERNAME: replicator
      PATRONI_REPLICATION_PASSWORD: replicator_secret
    volumes:
      - pg_replica1_data:/var/lib/postgresql/data
      - ./patroni/replica.yml:/etc/patroni/config.yml
    ports: ["5433:5432","8009:8008"]
    depends_on: [pg-primary]
    deploy: { resources: { limits: { memory: 4G } } }

  haproxy:
    image: haproxy:2.9
    container_name: c4-haproxy
    networks: [collab-net]
    volumes: [./haproxy/haproxy.cfg:/usr/local/etc/haproxy/haproxy.cfg:ro]
    ports: ["5000:5000","5001:5001","7000:7000"]

  # ─── Redis (cursor pub/sub + presence) ─────────────────────────
  redis:
    image: redis:7-alpine
    container_name: c4-redis
    networks: [collab-net]
    command: >
      redis-server
        --maxmemory 2gb
        --maxmemory-policy allkeys-lru
        --hz 20
        --notify-keyspace-events "Ex"
    ports: ["6379:6379"]
    deploy: { resources: { limits: { memory: 2G } } }

  # ─── 5-broker KRaft Kafka ──────────────────────────────────────
  kafka-1:
    <<: *kafka-common
    container_name: c4-kafka-1
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-1:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CollabCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
      KAFKA_LOG_CLEANUP_POLICY: 'compact,delete'
      KAFKA_LOG_RETENTION_MS: 604800000
    volumes: [kafka1_data:/var/lib/kafka/data]
    ports: ["9092:9092"]

  kafka-2:
    <<: *kafka-common
    container_name: c4-kafka-2
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-2:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CollabCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka2_data:/var/lib/kafka/data]
    ports: ["9093:9092"]

  kafka-3:
    <<: *kafka-common
    container_name: c4-kafka-3
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-3:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CollabCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka3_data:/var/lib/kafka/data]
    ports: ["9094:9092"]

  kafka-4:
    <<: *kafka-common
    container_name: c4-kafka-4
    environment:
      KAFKA_NODE_ID: 4
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-4:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CollabCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka4_data:/var/lib/kafka/data]
    ports: ["9095:9092"]

  kafka-5:
    <<: *kafka-common
    container_name: c4-kafka-5
    environment:
      KAFKA_NODE_ID: 5
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-5:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CollabCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka5_data:/var/lib/kafka/data]
    ports: ["9096:9092"]

  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.0
    container_name: c4-schema-registry
    networks: [collab-net]
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: 'kafka-1:9092,kafka-2:9092,kafka-3:9092'
      SCHEMA_REGISTRY_LISTENERS: 'http://0.0.0.0:8081'
    ports: ["8081:8081"]

  kafka-connect:
    image: debezium/connect:2.6
    container_name: c4-connect
    networks: [collab-net]
    environment:
      BOOTSTRAP_SERVERS: kafka-1:9092,kafka-2:9092,kafka-3:9092
      GROUP_ID: collab-connect
      CONFIG_STORAGE_TOPIC: collab-connect-configs
      OFFSET_STORAGE_TOPIC: collab-connect-offsets
      STATUS_STORAGE_TOPIC: collab-connect-status
      CONFIG_STORAGE_REPLICATION_FACTOR: 3
    ports: ["8083:8083"]
    depends_on: [kafka-1, kafka-2, kafka-3, pg-primary]

  clickhouse:
    image: clickhouse/clickhouse-server:24
    container_name: c4-clickhouse
    networks: [collab-net]
    environment:
      CLICKHOUSE_DB: collab
      CLICKHOUSE_USER: ddia
      CLICKHOUSE_PASSWORD: ddia_secret
    volumes: [clickhouse_data:/var/lib/clickhouse]
    ports: ["8123:8123","9000:9000"]
    deploy: { resources: { limits: { memory: 4G } } }

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: c4-kafka-ui
    networks: [collab-net]
    environment:
      KAFKA_CLUSTERS_0_NAME: collab
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka-1:9092,kafka-2:9092,kafka-3:9092,kafka-4:9092,kafka-5:9092
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
    ports: ["8080:8080"]

  prometheus:
    image: prom/prometheus:latest
    container_name: c4-prometheus
    networks: [collab-net]
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - prometheus_data:/prometheus
    ports: ["9090:9090"]

  grafana:
    image: grafana/grafana:latest
    container_name: c4-grafana
    networks: [collab-net]
    environment: { GF_SECURITY_ADMIN_PASSWORD: admin }
    volumes: [grafana_data:/var/lib/grafana]
    ports: ["3000:3000"]

  jaeger:
    image: jaegertracing/all-in-one:latest
    container_name: c4-jaeger
    networks: [collab-net]
    ports: ["16686:16686","4317:4317"]

  toxiproxy:
    image: ghcr.io/shopify/toxiproxy:2.9.0
    container_name: c4-toxiproxy
    networks: [collab-net]
    ports: ["8474:8474","5555:5555","6380:6380"]
```

---

## 8. Implementation Guide

### 8.1 DocumentService — OT Engine

```java
@Service
@Slf4j
public class DocumentService {

    private final DocumentRepository docRepo;
    private final DocumentOpRepository opRepo;
    private final DocumentSnapshotRepository snapshotRepo;
    private final OutboxRepository outboxRepo;
    private final KafkaTemplate<String, DocumentOpEvent> kafkaTemplate;
    private final SimpMessagingTemplate websocket;

    @Transactional
    public ApplyResult applyOperation(UUID docId,
                                       ClientOperation clientOp,
                                       UUID userId,
                                       String traceId) {
        // ① Idempotency: reject duplicate op (client retry safety)
        if (opRepo.existsByOpIdIdempotent(clientOp.getOpIdIdempotent())) {
            DocumentOp existing = opRepo
                .findByOpIdIdempotent(clientOp.getOpIdIdempotent());
            log.debug("Duplicate op {} skipped", clientOp.getOpIdIdempotent());
            return ApplyResult.alreadyApplied(existing.getServerVersion());
        }

        // ② Load document (pessimistic read for version consistency)
        Document doc = docRepo.findById(docId)
            .orElseThrow(() -> new DocumentNotFoundException(docId));

        // ③ Check access permission
        if (!hasEditAccess(docId, userId)) {
            throw new AccessDeniedException("User " + userId + " cannot edit " + docId);
        }

        // ④ OT: transform client op if behind server version
        DocumentOp serverOp = clientOp.toDomainOp();
        if (clientOp.getClientVersion() < doc.getCurrentVersion()) {
            List<DocumentOp> missedOps = opRepo
                .findByDocIdAndServerVersionBetween(
                    docId,
                    clientOp.getClientVersion() + 1,
                    doc.getCurrentVersion()
                );
            serverOp = transform(serverOp, missedOps);
            log.debug("Transformed op against {} missed ops", missedOps.size());
        }

        // ⑤ Assign server version
        long newVersion = doc.getCurrentVersion() + 1;
        serverOp.setServerVersion(newVersion);
        serverOp.setDocId(docId);
        serverOp.setUserId(userId);
        serverOp.setCreatedAt(Instant.now());

        // ⑥ Apply op to snapshot text
        String newText = applyOpToText(doc.getSnapshotText(), serverOp);
        doc.setSnapshotText(newText);
        doc.setCurrentVersion(newVersion);
        doc.setWordCount(countWords(newText));
        doc.setCharCount(newText.length());
        doc.setUpdatedAt(Instant.now());

        // ⑦ Persist (atomic: documents + document_ops + outbox)
        opRepo.save(serverOp);
        docRepo.save(doc);

        outboxRepo.save(OutboxEvent.builder()
            .aggregateType("Document")
            .aggregateId(docId)
            .eventType("DocumentOpApplied")
            .payload(Map.of(
                "doc_id",         docId,
                "op_type",        serverOp.getOpType(),
                "user_id",        userId,
                "server_version", newVersion,
                "char_delta",     serverOp.getOpType().equals("ins")
                                  ? serverOp.getContent().length()
                                  : -serverOp.getLength()
            ))
            .build());

        // ⑧ Create snapshot every 100 ops (avoid full replay on crash)
        if (newVersion % 100 == 0) {
            snapshotRepo.save(DocumentSnapshot.builder()
                .docId(docId)
                .snapshotVersion(newVersion)
                .content(newText)
                .wordCount(doc.getWordCount())
                .charCount(doc.getCharCount())
                .build());
            log.info("Snapshot created for doc {} at version {}", docId, newVersion);
        }

        // ⑨ Broadcast via WebSocket (real-time, before Kafka consumer lag)
        websocket.convertAndSend(
            "/topic/doc/" + docId,
            OpBroadcast.builder()
                .op(serverOp)
                .serverVersion(newVersion)
                .userId(userId)
                .timestamp(Instant.now())
                .build()
        );

        // ⑩ Publish to Kafka (for Streams reducer, analytics, persistence)
        String topic = "ops." + docId;
        kafkaTemplate.send(topic, docId.toString(),
            DocumentOpEvent.builder()
                .opId(serverOp.getOpId())
                .docId(docId)
                .serverVersion(newVersion)
                .op(serverOp)
                .traceId(traceId)
                .build()
        );

        log.info("Op applied: doc={} version={} type={} user={}",
            docId, newVersion, serverOp.getOpType(), userId);

        return ApplyResult.success(newVersion, serverOp);
    }

    // ── Core OT Transform ────────────────────────────────────────
    private DocumentOp transform(DocumentOp clientOp,
                                  List<DocumentOp> serverOps) {
        DocumentOp result = clientOp;
        for (DocumentOp serverOp : serverOps) {
            result = transformPair(result, serverOp);
        }
        return result;
    }

    private DocumentOp transformPair(DocumentOp a, DocumentOp b) {
        if ("ins".equals(a.getOpType()) && "ins".equals(b.getOpType())) {
            // Server insert before client insert → shift client right
            if (b.getPosition() <= a.getPosition()) {
                return a.withPosition(a.getPosition() + b.getContent().length());
            }
        } else if ("ins".equals(a.getOpType()) && "del".equals(b.getOpType())) {
            // Server deleted content before client insert
            int bEnd = b.getPosition() + b.getLength();
            if (bEnd <= a.getPosition()) {
                // Server delete entirely before client insert
                return a.withPosition(a.getPosition() - b.getLength());
            } else if (b.getPosition() < a.getPosition()) {
                // Server delete overlaps client insert position
                return a.withPosition(b.getPosition());
            }
        } else if ("del".equals(a.getOpType()) && "ins".equals(b.getOpType())) {
            if (b.getPosition() <= a.getPosition()) {
                return a.withPosition(a.getPosition() + b.getContent().length());
            } else if (b.getPosition() < a.getPosition() + a.getLength()) {
                return a.withLength(a.getLength() + b.getContent().length());
            }
        } else if ("del".equals(a.getOpType()) && "del".equals(b.getOpType())) {
            int aEnd = a.getPosition() + a.getLength();
            int bEnd = b.getPosition() + b.getLength();
            if (bEnd <= a.getPosition()) {
                return a.withPosition(a.getPosition() - b.getLength());
            } else if (b.getPosition() >= aEnd) {
                // No overlap
            } else {
                // Overlapping deletes: shrink or eliminate client delete
                int newStart = Math.min(a.getPosition(), b.getPosition());
                int overlapStart = Math.max(a.getPosition(), b.getPosition());
                int overlapEnd   = Math.min(aEnd, bEnd);
                int newLen = a.getLength() - (overlapEnd - overlapStart);
                if (newLen <= 0) return a.withLength(0);  // fully consumed
                return a.withPosition(newStart).withLength(newLen);
            }
        }
        return a;
    }

    // Apply op to text string (server-side materialisation)
    private String applyOpToText(String text, DocumentOp op) {
        if (text == null) text = "";
        return switch (op.getOpType()) {
            case "ins" -> {
                int pos = Math.min(op.getPosition(), text.length());
                yield text.substring(0, pos) + op.getContent() + text.substring(pos);
            }
            case "del" -> {
                int start = Math.min(op.getPosition(), text.length());
                int end   = Math.min(start + op.getLength(), text.length());
                yield text.substring(0, start) + text.substring(end);
            }
            default -> text;  // fmt, ret do not change text
        };
    }
}
```

### 8.2 WebSocket Controller — STOMP

```java
@Controller
@Slf4j
public class CollaborationController {

    private final DocumentService documentService;
    private final PresenceService presenceService;

    @MessageMapping("/doc/{docId}/op")
    @SendTo("/topic/doc/{docId}")
    public ResponseEntity<Void> receiveOperation(
            @DestinationVariable UUID docId,
            @Payload ClientOperation clientOp,
            Principal user,
            @Header(value = "traceparent", required = false) String traceparent) {

        log.debug("Op received: doc={} user={} type={} baseVer={}",
            docId, user.getName(), clientOp.getOpType(), clientOp.getClientVersion());

        ApplyResult result = documentService.applyOperation(
            docId,
            clientOp,
            UUID.fromString(user.getName()),
            traceparent
        );

        // @SendTo already broadcasts via SimpMessagingTemplate in DocumentService
        // Return empty — broadcast already done in service
        return ResponseEntity.ok().build();
    }

    @MessageMapping("/doc/{docId}/cursor")
    @SendTo("/topic/doc/{docId}/cursors")
    public CursorBroadcast receiveCursor(
            @DestinationVariable UUID docId,
            @Payload CursorPosition cursor,
            Principal user) {

        presenceService.updateCursor(docId, UUID.fromString(user.getName()), cursor);

        return CursorBroadcast.builder()
            .userId(user.getName())
            .position(cursor.getPosition())
            .color(presenceService.getUserColor(user.getName()))
            .timestamp(Instant.now())
            .build();
    }

    @MessageMapping("/doc/{docId}/join")
    public void joinDocument(@DestinationVariable UUID docId, Principal user) {
        presenceService.markOnline(docId, UUID.fromString(user.getName()));
        // Broadcast current cursors to new joiner
        Map<String, CursorPosition> cursors = presenceService.getAllCursors(docId);
        websocket.convertAndSendToUser(user.getName(), "/queue/cursors", cursors);
    }

    @MessageMapping("/doc/{docId}/leave")
    public void leaveDocument(@DestinationVariable UUID docId, Principal user) {
        presenceService.markOffline(docId, UUID.fromString(user.getName()));
    }
}
```

### 8.3 PresenceService — Redis Pub/Sub

```java
@Service
@Slf4j
public class PresenceService {

    private final StringRedisTemplate redis;
    private final SimpMessagingTemplate websocket;

    // User cursor: HSET cursor:{docId} {userId} "{pos}" EX 5
    public void updateCursor(UUID docId, UUID userId, CursorPosition cursor) {
        String key = "cursor:" + docId;
        String value = objectMapper.writeValueAsString(cursor);
        redis.opsForHash().put(key, userId.toString(), value);
        redis.expire(key, Duration.ofSeconds(30));  // key-level TTL

        // Pub/sub: notify all WebSocket servers about cursor update
        redis.convertAndSend("collab:doc:" + docId,
            objectMapper.writeValueAsString(Map.of(
                "type",    "cursor",
                "user_id", userId,
                "pos",     cursor.getPosition()
            ))
        );
    }

    // Get all live cursors for a document
    public Map<String, CursorPosition> getAllCursors(UUID docId) {
        Map<Object, Object> entries = redis.opsForHash()
            .entries("cursor:" + docId);
        return entries.entrySet().stream()
            .collect(Collectors.toMap(
                e -> e.getKey().toString(),
                e -> {
                    try {
                        return objectMapper.readValue(
                            e.getValue().toString(), CursorPosition.class);
                    } catch (Exception ex) {
                        return new CursorPosition(0);
                    }
                }
            ));
    }

    // Mark user online: HSET presence:{docId} {userId} {timestamp}
    public void markOnline(UUID docId, UUID userId) {
        redis.opsForHash().put(
            "presence:" + docId,
            userId.toString(),
            Instant.now().toString()
        );
        redis.expire("presence:" + docId, Duration.ofHours(1));
    }

    public void markOffline(UUID docId, UUID userId) {
        redis.opsForHash().delete("presence:" + docId, userId.toString());
    }

    // Assign deterministic color per user (for cursor display)
    public String getUserColor(String userId) {
        String[] COLORS = {"#FF6B6B","#4ECDC4","#45B7D1","#96CEB4",
                           "#FFEAA7","#DDA0DD","#98D8C8","#F7DC6F"};
        return COLORS[Math.abs(userId.hashCode()) % COLORS.length];
    }
}
```

---

## 9. Document History & Event Sourcing

### 9.1 Replay Document at Any Version

```java
@Service
public class DocumentHistoryService {

    /**
     * Replay document from its latest snapshot + subsequent ops.
     * More efficient than replaying from op 0 every time.
     */
    public DocumentState replayToVersion(UUID docId, long targetVersion) {
        // Find nearest snapshot before targetVersion
        DocumentSnapshot snapshot = snapshotRepo
            .findTopByDocIdAndSnapshotVersionLessThanEqualOrderBySnapshotVersionDesc(
                docId, targetVersion)
            .orElse(DocumentSnapshot.empty(docId));

        String text = snapshot.getContent();
        long fromVersion = snapshot.getSnapshotVersion();

        // Apply ops from snapshot version to targetVersion
        List<DocumentOp> ops = opRepo.findByDocIdAndServerVersionBetween(
            docId, fromVersion + 1, targetVersion);

        for (DocumentOp op : ops) {
            text = applyOpToText(text, op);
        }

        return DocumentState.builder()
            .docId(docId)
            .version(targetVersion)
            .content(text)
            .build();
    }

    /**
     * Diff between two versions — useful for "what changed?" view.
     */
    public List<DocumentOp> getOpsBetween(UUID docId,
                                           long fromVersion,
                                           long toVersion) {
        return opRepo.findByDocIdAndServerVersionBetween(
            docId, fromVersion + 1, toVersion);
    }

    /**
     * Export document in various formats.
     */
    public byte[] exportDocument(UUID docId, String format) {
        Document doc = docRepo.findById(docId).orElseThrow();
        String text = doc.getSnapshotText();

        return switch (format) {
            case "txt"  -> text.getBytes(StandardCharsets.UTF_8);
            case "md"   -> ("# " + doc.getTitle() + "\n\n" + text)
                            .getBytes(StandardCharsets.UTF_8);
            case "html" -> renderHtml(doc.getTitle(), text);
            default     -> throw new UnsupportedFormatException(format);
        };
    }
}
```

---

## 10. Kafka Streams — Document State Reducer

```java
@Configuration
public class DocumentStateTopology {

    @Bean
    public KafkaStreams documentStateStreams() {
        StreamsBuilder builder = new StreamsBuilder();

        // Reduce operation log per document → current state
        // Topic pattern: ops.{doc_id} (one topic per document)
        KStream<String, DocumentOpEvent> ops = builder.stream(
            Pattern.compile("ops\\..*"),  // wildcard: all ops.* topics
            Consumed.with(Serdes.String(), opEventSerde)
                .withTimestampExtractor(
                    (rec, prev) -> ((DocumentOpEvent) rec.value())
                        .getOp().getCreatedAt().toEpochMilli()
                )
        );

        // Aggregate ops per document into current state
        KTable<String, DocumentState> documentStates = ops
            .groupByKey()
            .aggregate(
                DocumentState::empty,
                (docId, opEvent, state) -> state.applyOp(opEvent.getOp()),
                Materialized.<String, DocumentState, KeyValueStore<Bytes, byte[]>>
                    as("document-state-store")
                    .withRetention(Duration.ofDays(7))
                    .withValueSerde(documentStateSerde)
            );

        // Periodic snapshot: every 100 ops → publish to snapshots topic
        documentStates
            .filter((docId, state) -> state.getOpCount() % 100 == 0)
            .toStream()
            .to("document-snapshots",
                Produced.with(Serdes.String(), documentStateSerde));

        // Word count trending: tumbling 5-min window per document
        ops
            .filter((k, v) -> "ins".equals(v.getOp().getOpType()))
            .groupByKey()
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
            .aggregate(
                () -> 0L,
                (docId, opEvent, count) ->
                    count + countWords(opEvent.getOp().getContent()),
                Materialized.as("words-per-5min-store")
            )
            .toStream()
            .map((wk, count) -> KeyValue.pair(
                wk.key(),
                WordCountEvent.builder()
                    .docId(wk.key())
                    .wordsAdded(count)
                    .windowStart(wk.window().startTime())
                    .build()
            ))
            .to("document-word-counts");

        Properties props = new Properties();
        props.put(APPLICATION_ID_CONFIG, "document-state-reducer-v1");
        props.put(BOOTSTRAP_SERVERS_CONFIG,
            "kafka-1:9092,kafka-2:9092,kafka-3:9092,kafka-4:9092,kafka-5:9092");
        props.put(PROCESSING_GUARANTEE_CONFIG, EXACTLY_ONCE_V2);
        props.put(REPLICATION_FACTOR_CONFIG, 3);
        props.put(NUM_STREAM_THREADS_CONFIG, 4);
        props.put(COMMIT_INTERVAL_MS_CONFIG, 100);
        props.put(CACHE_MAX_BYTES_BUFFERING_CONFIG, 10 * 1024 * 1024L);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.setUncaughtExceptionHandler((ex) -> {
            log.error("Uncaught streams exception", ex);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });
        streams.start();
        return streams;
    }
}
```

---

## 11. Chaos Engineering Scenarios

```bash
# ════════════════════════════════════════════════════════════════════
# CHAOS 1: Concurrent edit convergence test
# ════════════════════════════════════════════════════════════════════
# Create a test document
DOC_ID=$(curl -s -X POST http://localhost:8080/api/documents \
  -H 'Content-Type: application/json' \
  -d '{"title":"Convergence Test","content":"Hello World"}' | jq -r '.doc_id')

echo "Testing convergence on document: $DOC_ID"

# Simulate Alice at version 0: Insert("!", pos=11)
curl -X POST http://localhost:8080/api/documents/$DOC_ID/ops \
  -H 'Content-Type: application/json' \
  -d "{\"op_type\":\"ins\",\"position\":11,\"content\":\"!\",\"client_version\":0,\"op_id_idempotent\":\"$(uuidgen)\",\"user_id\":\"alice\"}"

# Simultaneously, Bob at version 0: Insert("Cruel ", pos=6)
curl -X POST http://localhost:8080/api/documents/$DOC_ID/ops \
  -H 'Content-Type: application/json' \
  -d "{\"op_type\":\"ins\",\"position\":6,\"content\":\"Cruel \",\"client_version\":0,\"op_id_idempotent\":\"$(uuidgen)\",\"user_id\":\"bob\"}"

# Check final document state — must be deterministic
sleep 1
FINAL=$(curl -s http://localhost:8080/api/documents/$DOC_ID | jq -r '.snapshot_text')
echo "Final document: '$FINAL'"
# Expected: "Hello Cruel World!" (OT correctly rebased Alice's op)

# ════════════════════════════════════════════════════════════════════
# CHAOS 2: Offline editing + batch reconnect
# ════════════════════════════════════════════════════════════════════
# Get current version
BASE_VERSION=$(curl -s http://localhost:8080/api/documents/$DOC_ID | jq '.current_version')

# While "offline" — generate 10 ops locally
OPS_JSON='[
  {"op_type":"ins","position":0,"content":"[OFFLINE] ","client_version":'$BASE_VERSION'},
  {"op_type":"ins","position":9,"content":"A","client_version":'$BASE_VERSION'},
  {"op_type":"ins","position":10,"content":"B","client_version":'$BASE_VERSION'}
]'

# Meanwhile, other user made 3 changes online
curl -X POST http://localhost:8080/api/documents/$DOC_ID/ops \
  -d '{"op_type":"ins","position":0,"content":"[ONLINE] ","client_version":'$BASE_VERSION'}'

# Reconnect and send offline batch (server transforms each)
echo "$OPS_JSON" | jq -c '.[]' | while read op; do
  curl -s -X POST http://localhost:8080/api/documents/$DOC_ID/ops \
    -H 'Content-Type: application/json' \
    -d "$op"
done

# Verify: final state includes both online and offline edits, in correct order
curl -s http://localhost:8080/api/documents/$DOC_ID | jq '.snapshot_text'

# ════════════════════════════════════════════════════════════════════
# CHAOS 3: DocumentSvc crash mid-op — idempotency
# ════════════════════════════════════════════════════════════════════
OP_ID=$(uuidgen)

# First call
curl -X POST http://localhost:8080/api/documents/$DOC_ID/ops \
  -d "{\"op_type\":\"ins\",\"position\":0,\"content\":\"Z\",\"client_version\":5,\"op_id_idempotent\":\"$OP_ID\"}"

# Second call (same op_id_idempotent — simulates network retry)
curl -X POST http://localhost:8080/api/documents/$DOC_ID/ops \
  -d "{\"op_type\":\"ins\",\"position\":0,\"content\":\"Z\",\"client_version\":5,\"op_id_idempotent\":\"$OP_ID\"}"

# Verify: "Z" appears exactly ONCE in the document
curl -s http://localhost:8080/api/documents/$DOC_ID | jq '.snapshot_text' | grep -o "Z" | wc -l
# Expected: 1

# ════════════════════════════════════════════════════════════════════
# CHAOS 4: Network partition — Toxiproxy delays
# ════════════════════════════════════════════════════════════════════
# Add 300ms latency to PostgreSQL
curl -X POST http://localhost:8474/proxies \
  -d '{"name":"pg","listen":"0.0.0.0:5555","upstream":"c4-pg-primary:5432"}'

curl -X POST http://localhost:8474/proxies/pg/toxics \
  -d '{"name":"pg-latency","type":"latency","attributes":{"latency":300,"jitter":50}}'

# Run convergence test under latency — ops should still converge
# Observe: p99 op latency increases, but consistency maintained
k6 run capstone4/scripts/convergence_load.js

# Remove toxic
curl -X DELETE http://localhost:8474/proxies/pg/toxics/pg-latency

# ════════════════════════════════════════════════════════════════════
# CHAOS 5: Patroni failover during active collaboration
# ════════════════════════════════════════════════════════════════════
# Start collaboration load
k6 run capstone4/scripts/collab_load.js &
K6_PID=$!

# Kill primary after 30s
sleep 30
docker stop c4-pg-primary

# Observe:
# - Patroni elects new leader (< 35s)
# - HikariCP reconnects automatically
# - In-flight ops: either succeed (replay) or client retries (idempotency)
# - No document content lost (WAL + replica = 0 data loss)

wait $K6_PID
docker start c4-pg-primary  # rejoin as replica

# ════════════════════════════════════════════════════════════════════
# CHAOS 6: WebSocket load — 10K concurrent connections
# ════════════════════════════════════════════════════════════════════
cat > capstone4/scripts/websocket_load.js << 'EOF'
import ws from 'k6/ws';
import { check, sleep } from 'k6';

export let options = {
  stages: [
    { duration: '1m',  target: 2500  },
    { duration: '3m',  target: 10000 },
    { duration: '1m',  target: 0     },
  ],
};

const DOC_ID = __ENV.DOC_ID;

export default function () {
  const url = `ws://localhost:8090/ws/doc/${DOC_ID}`;
  const res = ws.connect(url, null, (socket) => {
    socket.on('open',    () => socket.send(JSON.stringify({type:'join',docId:DOC_ID})));
    socket.on('message', (data) => { /* receive broadcast ops */ });
    socket.on('error',   (e) => console.error('WS error:', e));

    // Send one op per second
    socket.setInterval(() => {
      socket.send(JSON.stringify({
        type:     'op',
        op_type:  'ins',
        position: Math.floor(Math.random() * 100),
        content:  String.fromCharCode(65 + Math.floor(Math.random() * 26)),
        client_version: 0,
        op_id_idempotent: Math.random().toString(36).slice(2),
      }));
    }, 1000);

    socket.setTimeout(() => socket.close(), 180000);
  });

  check(res, { 'status is 101': (r) => r && r.status === 101 });
}
EOF

DOC_ID=$DOC_ID k6 run capstone4/scripts/websocket_load.js \
  --out json=capstone4/results/ws_load.json
```

---

## 12. Benchmark Targets & Validation

```bash
# Document convergence latency (time from send to all editors seeing op)
# Measure: send op → receive broadcast on subscriber WebSocket
# Target: < 500ms p99

# Replay document from snapshot
time curl -s "http://localhost:8080/api/documents/$DOC_ID/replay?target_version=5000" \
  > /dev/null
# Target: < 2s for 5000 ops (snapshot every 100 ops = max 100 ops replayed)

# ClickHouse: edit analytics
docker exec -it c4-clickhouse \
  clickhouse-client --user ddia --password ddia_secret --database collab << 'EOF'
-- Top 10 most actively edited documents (last 7 days)
SELECT
    doc_id,
    count() AS edit_count,
    sum(char_inserted) - sum(char_deleted) AS net_growth,
    uniqExact(user_id) AS unique_editors
FROM document_edit_sessions
WHERE session_start >= now() - INTERVAL 7 DAY
GROUP BY doc_id
ORDER BY edit_count DESC
LIMIT 10;
EOF
# Target: < 2s
```

**Results Template:**

```
═══════════════════════════════════════════════════════════════
  Capstone 4 — Collaborative Document Platform Benchmark
  Date: Aug 19, 2025
═══════════════════════════════════════════════════════════════
CONVERGENCE:
  Op apply p50:            ___ ms  (target: < 50ms)
  Op apply p99:            ___ ms  (target: < 200ms)
  Broadcast convergence p99: ___ ms (target: < 500ms)

CONCURRENT EDITORS:
  WebSocket connections:   ___   (target: 10,000)
  Ops/sec at 10K users:   ___   (target: > 5,000)

DOCUMENT HISTORY:
  Replay 5,000 ops:        ___s  (target: < 2s with snapshot)
  Replay from op 0 (no snap): ___s
  Snapshot creation overhead: ___ ms per 100 ops

CHAOS RESULTS:
  Concurrent edit convergence:  PASS ✅ / FAIL ❌
  Offline batch reconnect:       PASS ✅ / FAIL ❌
  Idempotent retry (0 duplicates): PASS ✅ / FAIL ❌
  Patroni failover:            ___s (target: < 35s, 0 data loss)
  WebSocket reconnect after failover: ___s

KAFKA STREAMS:
  State store size (10K docs): ___ MB
  State recovery after crash:  ___s
  Word count window latency:   ___ ms

CLICKHOUSE ANALYTICS:
  Edit trends query (7 days):  ___s  (target: < 2s)
  Collaboration graph query:   ___s
═══════════════════════════════════════════════════════════════
```

---

## 13. Key Tradeoffs

**Server-OT vs CRDT.** Server-OT is simpler to implement correctly in a week and leverages your existing Kafka total-order log as the authority. CRDTs (Y.js, Automerge) enable true peer-to-peer editing with no server round-trip, but require weeks to implement correctly — the GC problem for deleted nodes in the tree is notoriously difficult. For this capstone, Server-OT is the right choice.

**WebSocket broadcast vs Kafka for real-time delivery.** Broadcasting ops via WebSocket directly from DocumentSvc is faster than going through Kafka (avoids consumer lag). Kafka is still used for durability, Streams processing, and cross-instance fan-out (when multiple DocumentSvc instances are running). This dual-path is intentional: WebSocket = speed, Kafka = correctness.

**Redis pub/sub for cursor vs Kafka for cursor.** Cursor positions are ephemeral — they have no business value and expire in 5 seconds. Using Kafka for cursors would create millions of tiny, short-lived messages polluting the cluster. Redis pub/sub is the correct choice: in-memory, sub-millisecond, automatic expiry, no persistence needed.

**Snapshot every 100 ops.** Without snapshots, replaying a 10,000-op document takes ~10 seconds. With snapshots every 100 ops, the worst case is replaying 99 ops from the most recent snapshot — under 100ms. The trade-off is storage: each snapshot is a full copy of the document content. For a 100KB document with 100-op snapshots, you store 100 snapshots × 100KB = 10MB of history. Acceptable for most documents.

**document_ops partition pruning requires doc_id + created_at.** The same constraint as Capstone 1 `ledger_entries`: all queries on `document_ops` must include a date range to trigger partition pruning. A query like `SELECT * FROM document_ops WHERE doc_id = X` reads ALL monthly partitions. The `server_version` B-Tree index covers this for version-range replays, but you must enforce date range at the application layer for analytics queries.

**OT vs last-write-wins.** LWW (Redis, many eventually consistent systems) is simpler: latest timestamp wins. For collaborative editing, LWW silently discards concurrent writes — Alice types "Hello", Bob types "World" simultaneously, one is lost. OT preserves both authors' intent. The complexity cost of OT is completely justified here.

---

## 14. Self-Assessment

1. Alice is at version 42. She inserts "X" at position 10. Meanwhile, Bob (also at version 42) inserts "YZ" at position 5. Bob's op is applied first (arrives first in Kafka). Draw the exact transform calculation for Alice's op and show the final document state.

2. A document has 500 ops since the last snapshot (taken at version 4,500). A client requests the document at version 4,800. Walk through the exact database queries and computation steps. How many ops are replayed?

3. You have 10,000 concurrent editors on the same document. Each sends 1 op/second. The `documents` table UPDATE for version increment is now serialised through a single row. At what point does this become a bottleneck, and what are two architectural approaches to mitigate it?

4. The Kafka Streams OT Reducer crashes with 50,000 unprocessed ops in the `ops.{doc_id}` topic. How does state recovery work? What is the recovery time if the state store (RocksDB) is 2GB and Kafka throughput is 200MB/s?

5. Your WebSocket servers are horizontally scaled to 3 instances. Editor A is on instance 1, Editor B is on instance 2. Editor A sends an op. How does Editor B receive the broadcast? Trace the exact path through every component.

6. Explain why you use `op_id_idempotent` (client-generated UUID) rather than the `op_id` (server-generated) for deduplication. What failure scenario does this prevent?

---

## 15. Deliverables Checklist

- [ ] Concurrent edit convergence test: "Hello Cruel World!" result verified
- [ ] Offline batch test: 10 ops applied correctly after 3 server ops
- [ ] Idempotency: same `op_id_idempotent` twice → op applied exactly once
- [ ] OT transform unit tests: all 4 op-type combinations (ins-ins, ins-del, del-ins, del-del)
- [ ] WebSocket load: 10K concurrent connections sustained
- [ ] Document replay: version 5,000 in < 2s (with snapshot)
- [ ] Patroni failover: < 35s, 0 document content lost (version comparison)
- [ ] Redis cursor presence: visible within 200ms to all editors
- [ ] Kafka Streams state recovery: < 30s after crash
- [ ] ClickHouse edit analytics: 7-day query < 2s
- [ ] ADR: Server-OT vs CRDT with justification
- [ ] ADR: WebSocket direct broadcast vs Kafka-only broadcast
- [ ] ADR: Redis cursor vs Kafka cursor
- [ ] ADR: Snapshot frequency (100 ops) trade-off
- [ ] Distributed trace in Jaeger: full op path (WS → DocumentSvc → PG → Kafka → Streams)
- [ ] Grafana SLO dashboard: op apply p99 < 200ms, WS connections 10K

---

## 16. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.9 pp.321–327 | Consistency Guarantees — eventual consistency and convergence |
| Ch.9 pp.174–190 | Detecting Concurrent Writes — CRDTs and convergent structures |
| Ch.11 pp.459–463 | State, Streams, and Immutability — event sourcing |
| Ch.7 pp.228–233 | Single-Object and Multi-Object Operations |

### Deep-Dive Resources

- **"Operational Transformation FAQ"** — operational-transformation.github.io — complete OT theory with all 4 transform cases
- **"Y.js: A CRDT for arbitrary data types"** — Kevin Jahns (github.com/yjs/yjs) — the most production-ready CRDT library, used by many collaborative editors
- **"Differential Synchronization"** — Neil Fraser (Google) — alternative to OT used in some Google products
- **"Building a Real-Time Collaborative Editor"** — Figma Engineering Blog — production insights from building collaborative editing at scale
- **"How Google Docs handles concurrent editing"** — googleblog.com — OT at Google scale
- **"ShareDB"** — share.github.io/sharedb — open-source OT library and server framework
- **Spring WebSocket STOMP** — docs.spring.io/spring-framework/docs/current/reference/html/web.html#websocket
- **"Redis Pub/Sub"** — redis.io/docs/manual/pubsub — for presence and cursor backplane

### Tools for This Capstone

| Tool | Purpose |
|---|---|
| k6 WebSocket extension | Load testing WebSocket connections |
| wscat | Manual WebSocket testing (`npm i -g wscat`) |
| Redis CLI | Inspect cursor and presence keys live |
| ClickHouse Play UI `:8123/play` | Interactive analytics queries |
| Jaeger UI `:16686` | End-to-end trace for each op |

---

**Commit message:**
`feat(capstone4): real-time collaborative docs — server-OT · event-sourced op log · 10K concurrent editors · Kafka Streams reducer · Redis cursor presence`
