# Capstone 3 — Multi-Region Event-Driven Commerce Platform

> **Week 12 | Aug 10–14 | Target: 50K TPS peak / Saga < 8s / Cross-region lag < 5s**
> **Prerequisite phases: All 4 phases complete (PostgreSQL HA, Distributed Theory, Kafka, CDC)**

---

## Table of Contents

1. [Why This Is Hard](#1-why-this-is-hard)
2. [Architecture Design](#2-architecture-design)
3. [C4 Diagrams](#3-c4-diagrams)
4. [The 7-Step Orchestrated Saga](#4-the-7-step-orchestrated-saga)
5. [Data Model](#5-data-model)
6. [Infrastructure Setup — Multi-Region](#6-infrastructure-setup--multi-region)
7. [Implementation Guide](#7-implementation-guide)
8. [Schema Evolution Lab](#8-schema-evolution-lab)
9. [Chaos Engineering Scenarios](#9-chaos-engineering-scenarios)
10. [Benchmark Targets & Validation](#10-benchmark-targets--validation)
11. [Key Tradeoffs](#11-key-tradeoffs)
12. [Weeks 12 Self-Assessment](#12-self-assessment)
13. [Deliverables Checklist](#13-deliverables-checklist)
14. [Further Reading & External References](#14-further-reading--external-references)

---

## 1. Why This Is Hard

```
┌──────────────────────────────────────────────────────────────────┐
│              Multi-Region Commerce — Core Challenges             │
│                                                                  │
│  CHALLENGE 1: 7-step distributed saga with compensation          │
│  Each step a local transaction on a different microservice       │
│  Failure at step 4 must compensate steps 3, 2, 1 in reverse    │
│  → Orchestrated saga: SagaOrchestrator holds durable state      │
│  → Timeout watchdog: each step has max 2s, saga max 10min       │
│  → Every step idempotent (Kafka consumer retries possible)       │
│                                                                  │
│  CHALLENGE 2: 50K TPS peak during flash sales                   │
│  Ramp 0 → 50K TPS in 30 seconds (Black Friday simulation)      │
│  Inventory reservation: optimistic locking + pre-allocated pool  │
│  Database partitioning: orders RANGE monthly (50K rows/sec)      │
│  Kafka: acks=all, min.insync.replicas=2, 48 partitions          │
│                                                                  │
│  CHALLENGE 3: Cross-region CDC < 5s lag                         │
│  Region A (Mumbai) primary → MirrorMaker 2 → Region B (DR)     │
│  Normal: Region B consumers read-only                           │
│  Failover: Region B consumers switch to become primary in < 60s │
│                                                                  │
│  CHALLENGE 4: Schema evolution without consumer downtime        │
│  v1 → v2 → v3 Avro schemas deployed with old consumers running  │
│  FULL_TRANSITIVE: every version compatible with ALL prior ones   │
│  Incompatible schema → Schema Registry rejects at registration  │
│                                                                  │
│  CHALLENGE 5: Exactly-once end-to-end                           │
│  PostgreSQL outbox → Debezium → Kafka → downstream DB           │
│  Idempotency key in every saga step + consumer dedup table      │
│  DLQ: poison messages quarantined < 60s, never block pipeline   │
└──────────────────────────────────────────────────────────────────┘
```

---

## 2. Architecture Design

### 2.1 System Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│         Multi-Region Commerce Platform — Full Architecture       │
│                                                                  │
│  Region A (Mumbai — PRIMARY)                                     │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  API Gateway (Kong) → HAProxy :5000 (write)             │    │
│  │                                                         │    │
│  │  ┌──────┐ ┌──────────┐ ┌───────────┐ ┌──────────────┐  │    │
│  │  │Order │ │Payment   │ │Inventory  │ │FraudSvc      │  │    │
│  │  │Svc   │ │Svc       │ │Svc        │ │ML risk score │  │    │
│  │  └──┬───┘ └────┬─────┘ └─────┬─────┘ └──────┬───────┘  │    │
│  │     └──────────┴─────────────┴────────────────┘         │    │
│  │                     │                                   │    │
│  │  ┌──────────────────▼────────────────────────────────┐  │    │
│  │  │  SagaOrchestrator (central · PostgreSQL state)    │  │    │
│  │  └──────────────────┬────────────────────────────────┘  │    │
│  │                     │                                   │    │
│  │  ┌──────────────────▼────────────────────────────────┐  │    │
│  │  │  PostgreSQL HA (Patroni)                          │  │    │
│  │  │  orders: RANGE monthly · inventory: versioned     │  │    │
│  │  │  saga_instances · outbox_events                   │  │    │
│  │  └──────────────────┬────────────────────────────────┘  │    │
│  │                     │ WAL → Debezium                    │    │
│  │  ┌──────────────────▼────────────────────────────────┐  │    │
│  │  │  Kafka Cluster A (5 brokers · RF=3 · 48 parts)   │  │    │
│  │  │  Schema Registry · Avro FULL_TRANSITIVE           │  │    │
│  │  └──────────────────┬────────────────────────────────┘  │    │
│  └─────────────────────┼───────────────────────────────────┘    │
│                        │ MirrorMaker 2 (active-passive)         │
│  Region B (Singapore — DR)                                       │
│  ┌─────────────────────▼───────────────────────────────────┐    │
│  │  Kafka Cluster B (3 brokers · RF=3)                     │    │
│  │  Read-only consumers during normal operation             │    │
│  │  PostgreSQL Replica (standby for DR)                    │    │
│  │  Failover: consumers switch bootstrap to Cluster B      │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                  │
│  Observability: Prometheus → Grafana (SLO) · Jaeger · Loki      │
│  Chaos: Toxiproxy · Pumba (container kill)                       │
└──────────────────────────────────────────────────────────────────┘
```

---

## 3. C4 Diagrams

### 3.1 C4 Context Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│  [System Context] Commerce Platform                              │
│                                                                  │
│  ┌──────────┐                                                    │
│  │ Customer │──── place order ──▶ ┌──────────────────────────┐  │
│  │ (Browser │◀─── confirmation ── │  Commerce Platform       │  │
│  │ / Mobile)│                     │  Orders · Payments ·     │  │
│  └──────────┘                     │  Inventory · Shipping    │  │
│                                   └──────────┬───────────────┘  │
│  ┌──────────┐                                │                   │
│  │ Payment  │◀── payment authorisation ──────┤                   │
│  │ Gateway  │                                │                   │
│  └──────────┘                                │                   │
│  ┌──────────┐                                │                   │
│  │ Courier  │◀── AWB label · status ─────────┤                   │
│  │ API      │                                │                   │
│  └──────────┘                                │                   │
│  ┌──────────┐                                │                   │
│  │ Customer │◀── email / SMS notification ───┘                   │
│  │ Notif.   │                                                    │
│  └──────────┘                                                    │
└──────────────────────────────────────────────────────────────────┘
```

### 3.2 C4 Container Diagram — Region A

```
┌──────────────────────────────────────────────────────────────────┐
│  [Containers] Commerce Platform — Region A (Primary)             │
│                                                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  API Gateway (Kong :8000)                                  │ │
│  │  Rate limiting · Auth JWT · TLS · Request routing          │ │
│  └───────────────────────────┬────────────────────────────────┘ │
│                              │                                   │
│  ┌──────┐ ┌──────────┐ ┌───▼─────┐ ┌──────────┐ ┌──────────┐  │
│  │Order │ │Payment   │ │Inventory│ │Warehouse │ │Shipping  │  │
│  │:8081 │ │:8082     │ │:8083    │ │:8084     │ │:8085     │  │
│  └──┬───┘ └────┬─────┘ └────┬────┘ └────┬─────┘ └────┬─────┘  │
│     └──────────┴────────────┴─────▲──────┴────────────┘         │
│                              │    │  JDBC (write :5000)          │
│  ┌───────────────────────────▼────┴──────────────────────────┐  │
│  │  SagaOrchestrator :8090                                   │  │
│  │  State machine · 7-step · saga_instances in PostgreSQL    │  │
│  │  Timeout watchdog (30s scan) · Kafka command/reply topics  │  │
│  └───────────────────────────┬───────────────────────────────┘  │
│                              │ JDBC                              │
│  ┌───────────────────────────▼───────────────────────────────┐  │
│  │  PostgreSQL HA (Patroni: Primary + 2 Replicas)            │  │
│  │  Replication Slot: debezium_slot                          │  │
│  │  Tables: orders, inventory, saga_instances, outbox_events  │  │
│  └───────────────────────────┬───────────────────────────────┘  │
│                              │ WAL + Debezium                    │
│  ┌───────────────────────────▼───────────────────────────────┐  │
│  │  Kafka Cluster A (5 brokers · KRaft · RF=3 · 48 parts)   │  │
│  │  Schema Registry (Avro FULL_TRANSITIVE) · Kafka Connect   │  │
│  └───────┬───────────────────────────────────┬───────────────┘  │
│          │ MirrorMaker 2                     │ sink connectors   │
│  ┌───────▼────────┐              ┌───────────▼────────────────┐  │
│  │  Kafka         │              │  Elasticsearch :9200       │  │
│  │  Cluster B (DR)│              │  Order search · < 1s CDC   │  │
│  └────────────────┘              └────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### 3.3 C4 Component — SagaOrchestrator

```
┌──────────────────────────────────────────────────────────────────┐
│  [Component] SagaOrchestrator Internal Structure                 │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │  SagaOrchestrator Service                                │   │
│  │                                                          │   │
│  │  ┌───────────────────────────────────────────────────┐  │   │
│  │  │  KafkaListener: payment-replies, inventory-replies │  │   │
│  │  │                  fraud-replies, warehouse-replies  │  │   │
│  │  │                  shipping-replies, order-replies   │  │   │
│  │  └──────────────────────┬────────────────────────────┘  │   │
│  │                         │ reply received                 │   │
│  │  ┌──────────────────────▼────────────────────────────┐  │   │
│  │  │  State Transition Engine                           │  │   │
│  │  │  success → advanceToNextStep()                     │  │   │
│  │  │  failure → startCompensation()                     │  │   │
│  │  │  timeout → watchdog triggers startCompensation()   │  │   │
│  │  └──────────────────────┬────────────────────────────┘  │   │
│  │                         │                               │   │
│  │  ┌──────────────────────▼────────────────────────────┐  │   │
│  │  │  Kafka Producer: payment-commands                  │  │   │
│  │  │                  inventory-commands                │  │   │
│  │  │                  fraud-commands                    │  │   │
│  │  │                  warehouse-commands                │  │   │
│  │  │                  shipping-commands                 │  │   │
│  │  │                  order-commands                    │  │   │
│  │  └──────────────────────┬────────────────────────────┘  │   │
│  │                         │ persists state                │   │
│  │  ┌──────────────────────▼────────────────────────────┐  │   │
│  │  │  SagaInstanceRepository → PostgreSQL              │  │   │
│  │  │  saga_instances · saga_steps                      │  │   │
│  │  └───────────────────────────────────────────────────┘  │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
│  @Scheduled every 30s: scan timeout_at < now() → compensate     │
└──────────────────────────────────────────────────────────────────┘
```

---

## 4. The 7-Step Orchestrated Saga

### 4.1 Saga Flow Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│              7-Step Order Saga — Happy Path                      │
│                                                                  │
│  STEP 1: ORDER_CREATED                                           │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  OrderSvc: INSERT order + INSERT outbox_event (same txn)   │ │
│  │  SagaOrchestrator: creates saga_instance, triggers step 2  │ │
│  │  Kafka command: → payment-commands                         │ │
│  └──────────────────────────────────────┬───────────────────┘  │
│                                         ▼                        │
│  STEP 2: PAYMENT_RESERVED                                        │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  PaymentSvc: hold amount from balance (optimistic lock)     │ │
│  │  Compensation (if later step fails): RELEASE_PAYMENT_HOLD  │ │
│  │  Kafka reply: → payment-replies (SUCCESS / FAILURE)        │ │
│  └──────────────────────────────────────┬───────────────────┘  │
│                                         ▼                        │
│  STEP 3: INVENTORY_RESERVED                                      │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  InventorySvc: decrement available, increment reserved      │ │
│  │  Optimistic lock: version column prevents oversell          │ │
│  │  Compensation: RELEASE_INVENTORY_RESERVATION               │ │
│  └──────────────────────────────────────┬───────────────────┘  │
│                                         ▼                        │
│  STEP 4: FRAUD_CHECK_PASSED (async, 2s timeout)                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  FraudSvc: ML model scores transaction risk (0.0–1.0)      │ │
│  │  Timeout: if no reply in 2s → auto-approve (score < 0.3)  │ │
│  │  Score > 0.8 → FRAUD_DETECTED → triggers compensation      │ │
│  └──────────────────────────────────────┬───────────────────┘  │
│                                         ▼                        │
│  STEP 5: WAREHOUSE_PICK_CREATED                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  WarehouseSvc: create pick task for warehouse worker       │ │
│  │  Assigns to nearest warehouse with stock                   │ │
│  │  Compensation: CANCEL_PICK_TASK                            │ │
│  └──────────────────────────────────────┬───────────────────┘  │
│                                         ▼                        │
│  STEP 6: SHIPPING_LABEL_GENERATED                                │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  ShippingSvc: call courier API → AWB number + label PDF    │ │
│  │  Compensation: CANCEL_SHIPPING_LABEL (courier API cancel)  │ │
│  └──────────────────────────────────────┬───────────────────┘  │
│                                         ▼                        │
│  STEP 7: ORDER_CONFIRMED ✅                                      │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  OrderSvc: status = CONFIRMED · debit held payment (final) │ │
│  │  NotificationSvc: email + SMS to customer                  │ │
│  │  Total happy path target: < 8 seconds                     │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  COMPENSATION CHAIN (triggered on any step failure):             │
│  Step N fails → compensate N-1, N-2 ... down to 1               │
│  Each compensation is idempotent (safe to retry on Kafka redeliv)│
│  Total compensation target: < 15 seconds                         │
└──────────────────────────────────────────────────────────────────┘
```

### 4.2 Orchestration vs Choreography Decision

```
┌──────────────────────────────────────────────────────────────────┐
│  CHOREOGRAPHY: each service emits next event                     │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  OrderCreated → PaymentSvc reacts → PaymentReserved        │ │
│  │  → InventorySvc reacts → InventoryReserved → ...           │ │
│  │                                                            │ │
│  │  Pros: loose coupling, each service independent            │ │
│  │  Cons: saga state invisible, debugging = trace 7 topics    │ │
│  │        cyclic dependency risk, compensation complex         │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  ORCHESTRATION: SagaOrchestrator issues commands ✅ (chosen)     │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  SagaOrchestrator sends command → service replies          │ │
│  │  Single place to see current step, history, timeout        │ │
│  │  Jaeger trace shows all steps end-to-end                   │ │
│  │                                                            │ │
│  │  Pros: visible state, easy debugging, clear compensation   │ │
│  │  Cons: central coupling (not single point of FAILURE       │ │
│  │        — SagaOrchestrator is HA, saga state in PostgreSQL) │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  Decision: Orchestration. With 7 steps + compensations,          │
│  choreography becomes undebuggable in production.               │
└──────────────────────────────────────────────────────────────────┘
```

---

## 5. Data Model

```sql
-- ── ORDERS (Range monthly · 50K rows/sec at peak) ─────────────────────
CREATE TABLE orders (
    order_id        UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     UUID         NOT NULL,
    total_amount    NUMERIC(12,2) NOT NULL CHECK (total_amount > 0),
    currency        CHAR(3)      NOT NULL DEFAULT 'INR',
    status          VARCHAR(30)  NOT NULL DEFAULT 'CREATED',
    items           JSONB        NOT NULL,         -- [{sku, qty, price}]
    shipping_addr   JSONB        NOT NULL,
    metadata        JSONB,
    idempotency_key UUID         NOT NULL UNIQUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
) PARTITION BY RANGE (created_at);

-- Monthly partitions Aug–Dec 2025
CREATE TABLE orders_2025_08 PARTITION OF orders
    FOR VALUES FROM ('2025-08-01') TO ('2025-09-01');
CREATE TABLE orders_2025_09 PARTITION OF orders
    FOR VALUES FROM ('2025-09-01') TO ('2025-10-01');
CREATE TABLE orders_2025_10 PARTITION OF orders
    FOR VALUES FROM ('2025-10-01') TO ('2025-11-01');
CREATE TABLE orders_2025_11 PARTITION OF orders
    FOR VALUES FROM ('2025-11-01') TO ('2025-12-01');
CREATE TABLE orders_2025_12 PARTITION OF orders
    FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');

CREATE INDEX idx_orders_customer ON orders(customer_id, created_at DESC);

-- ── INVENTORY (Optimistic lock · prevents oversell) ────────────────────
CREATE TABLE inventory (
    sku              VARCHAR(100)  PRIMARY KEY,
    product_name     VARCHAR(500)  NOT NULL,
    available        INT           NOT NULL DEFAULT 0 CHECK (available >= 0),
    reserved         INT           NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    version          BIGINT        NOT NULL DEFAULT 0,
    warehouse_id     VARCHAR(50)   NOT NULL,
    last_updated     TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Reserve inventory (optimistic lock prevents oversell)
-- Returns 0 rows if concurrent update changed version → retry
UPDATE inventory
SET available = available - :qty,
    reserved  = reserved  + :qty,
    version   = version   + 1,
    last_updated = now()
WHERE sku     = :sku
  AND version = :knownVersion
  AND available >= :qty;

-- ── SAGA INSTANCES (Orchestrator state) ────────────────────────────────
CREATE TABLE saga_instances (
    saga_id         UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        UUID         NOT NULL UNIQUE,
    saga_type       VARCHAR(50)  NOT NULL DEFAULT 'ORDER_FULFILLMENT',
    current_step    INT          NOT NULL DEFAULT 1,
    saga_state      VARCHAR(30)  NOT NULL DEFAULT 'IN_PROGRESS',
    -- Stores context needed for compensations (payment_hold_id, reservation_id etc.)
    context         JSONB        NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    timeout_at      TIMESTAMPTZ  NOT NULL DEFAULT now() + INTERVAL '10 minutes'
);

CREATE INDEX idx_saga_timeout ON saga_instances(timeout_at)
    WHERE saga_state = 'IN_PROGRESS';

-- ── SAGA STEPS (Audit trail per step) ─────────────────────────────────
CREATE TABLE saga_steps (
    step_id         UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    saga_id         UUID         NOT NULL REFERENCES saga_instances(saga_id),
    step_number     INT          NOT NULL,
    step_name       VARCHAR(100) NOT NULL,
    step_state      VARCHAR(30)  NOT NULL DEFAULT 'PENDING',
    idempotency_key UUID         NOT NULL UNIQUE,
    attempt_count   INT          NOT NULL DEFAULT 0,
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    compensation_at TIMESTAMPTZ,
    error_message   TEXT
);

-- ── OUTBOX EVENTS (Transactional outbox) ───────────────────────────────
CREATE TABLE outbox_events (
    event_id        UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         JSONB        NOT NULL,
    headers         JSONB,
    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- ── PROCESSED EVENTS (Consumer idempotency dedup) ─────────────────────
CREATE TABLE processed_events (
    event_id        UUID         PRIMARY KEY,
    processor_group VARCHAR(100) NOT NULL,
    processed_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);
```

---

## 6. Infrastructure Setup — Multi-Region

### 6.1 Directory Setup

```powershell
mkdir C:\ddia-study\capstone3\docker
mkdir C:\ddia-study\capstone3\docker\mm2
mkdir C:\ddia-study\capstone3\docker\patroni
mkdir C:\ddia-study\capstone3\docker\haproxy
mkdir C:\ddia-study\capstone3\docker\init-scripts
mkdir C:\ddia-study\capstone3\results
mkdir C:\ddia-study\capstone3\scripts
```

### 6.2 Docker Compose — Full Multi-Region Stack

**`C:\ddia-study\capstone3\docker\docker-compose.yml`:**

```yaml
version: '3.9'

# Two simulated regions on your local machine
# Region A: 172.21.0.0/24  Region B: 172.22.0.0/24

networks:
  region-a:
    driver: bridge
    ipam:
      config:
        - subnet: 172.21.0.0/24
  region-b:
    driver: bridge
    ipam:
      config:
        - subnet: 172.22.0.0/24
  shared:
    driver: bridge

volumes:
  pg_primary_data: pg_replica1_data: pg_replica2_data:
  etcd1_data: etcd2_data: etcd3_data:
  kafka_a1_data: kafka_a2_data: kafka_a3_data:
  kafka_b1_data: kafka_b2_data: kafka_b3_data:
  es_data: grafana_data: prometheus_data:

services:

  # ─── etcd cluster for Patroni ──────────────────────────────────
  etcd1:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: c3-etcd1
    networks: [region-a]
    environment:
      ETCD_NAME: etcd1
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd1:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd1:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_TOKEN: c3-etcd-cluster
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes: [etcd1_data:/etcd-data]
  etcd2:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: c3-etcd2
    networks: [region-a]
    environment:
      ETCD_NAME: etcd2
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd2:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd2:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_TOKEN: c3-etcd-cluster
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes: [etcd2_data:/etcd-data]
  etcd3:
    image: quay.io/coreos/etcd:v3.5.12
    container_name: c3-etcd3
    networks: [region-a]
    environment:
      ETCD_NAME: etcd3
      ETCD_LISTEN_CLIENT_URLS: http://0.0.0.0:2379
      ETCD_ADVERTISE_CLIENT_URLS: http://etcd3:2379
      ETCD_LISTEN_PEER_URLS: http://0.0.0.0:2380
      ETCD_INITIAL_ADVERTISE_PEER_URLS: http://etcd3:2380
      ETCD_INITIAL_CLUSTER: "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"
      ETCD_INITIAL_CLUSTER_TOKEN: c3-etcd-cluster
      ETCD_INITIAL_CLUSTER_STATE: new
    volumes: [etcd3_data:/etcd-data]

  # ─── Patroni PostgreSQL HA ──────────────────────────────────────
  pg-primary:
    image: patroni/patroni:3.3.0
    container_name: c3-pg-primary
    networks: [region-a]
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
    container_name: c3-pg-replica1
    networks: [region-a]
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
    container_name: c3-haproxy
    networks: [region-a]
    volumes: [./haproxy/haproxy.cfg:/usr/local/etc/haproxy/haproxy.cfg:ro]
    ports: ["5000:5000","5001:5001","7000:7000"]
    depends_on: [pg-primary, pg-replica1]

  # ─── Region A Kafka (3-broker for resource efficiency) ─────────
  kafka-a-1:
    image: confluentinc/cp-kafka:7.6.0
    container_name: c3-kafka-a-1
    networks: [region-a, shared]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-a-1:9093,2@kafka-a-2:9093,3@kafka-a-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,EXTERNAL://0.0.0.0:29092'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-a-1:9092,EXTERNAL://localhost:29092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'RegionACommerce001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
      KAFKA_LOG_RETENTION_MS: 604800000
      KAFKA_COMPRESSION_TYPE: snappy
    volumes: [kafka_a1_data:/var/lib/kafka/data]
    ports: ["9092:9092","29092:29092"]
    deploy: { resources: { limits: { memory: 3G } } }

  kafka-a-2:
    image: confluentinc/cp-kafka:7.6.0
    container_name: c3-kafka-a-2
    networks: [region-a, shared]
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-a-1:9093,2@kafka-a-2:9093,3@kafka-a-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-a-2:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'RegionACommerce001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
    volumes: [kafka_a2_data:/var/lib/kafka/data]
    ports: ["9093:9092"]
    deploy: { resources: { limits: { memory: 3G } } }

  kafka-a-3:
    image: confluentinc/cp-kafka:7.6.0
    container_name: c3-kafka-a-3
    networks: [region-a, shared]
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-a-1:9093,2@kafka-a-2:9093,3@kafka-a-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-a-3:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'RegionACommerce001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 48
    volumes: [kafka_a3_data:/var/lib/kafka/data]
    ports: ["9094:9092"]
    deploy: { resources: { limits: { memory: 3G } } }

  # ─── Region B Kafka (DR) ────────────────────────────────────────
  kafka-b-1:
    image: confluentinc/cp-kafka:7.6.0
    container_name: c3-kafka-b-1
    networks: [region-b, shared]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-b-1:9093,2@kafka-b-2:9093,3@kafka-b-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,EXTERNAL://0.0.0.0:39092'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-b-1:9092,EXTERNAL://localhost:39092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'RegionBCommerce001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka_b1_data:/var/lib/kafka/data]
    ports: ["9095:9092","39092:39092"]
    deploy: { resources: { limits: { memory: 2G } } }

  kafka-b-2:
    image: confluentinc/cp-kafka:7.6.0
    container_name: c3-kafka-b-2
    networks: [region-b, shared]
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-b-1:9093,2@kafka-b-2:9093,3@kafka-b-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-b-2:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'RegionBCommerce001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka_b2_data:/var/lib/kafka/data]
    ports: ["9096:9092"]
    deploy: { resources: { limits: { memory: 2G } } }

  kafka-b-3:
    image: confluentinc/cp-kafka:7.6.0
    container_name: c3-kafka-b-3
    networks: [region-b, shared]
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-b-1:9093,2@kafka-b-2:9093,3@kafka-b-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-b-3:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'RegionBCommerce001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka_b3_data:/var/lib/kafka/data]
    ports: ["9097:9092"]
    deploy: { resources: { limits: { memory: 2G } } }

  # ─── MirrorMaker 2 ─────────────────────────────────────────────
  mirrormaker2:
    image: confluentinc/cp-kafka:7.6.0
    container_name: c3-mirrormaker2
    networks: [region-a, region-b, shared]
    command: /usr/bin/connect-mirror-maker /etc/kafka/mm2.properties
    volumes:
      - ./mm2/mm2.properties:/etc/kafka/mm2.properties:ro
    deploy: { resources: { limits: { memory: 1G } } }
    depends_on: [kafka-a-1, kafka-a-2, kafka-a-3, kafka-b-1, kafka-b-2, kafka-b-3]

  # ─── Schema Registry (Region A) ────────────────────────────────
  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.0
    container_name: c3-schema-registry
    networks: [region-a]
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: 'kafka-a-1:9092,kafka-a-2:9092,kafka-a-3:9092'
      SCHEMA_REGISTRY_LISTENERS: 'http://0.0.0.0:8081'
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 3
    ports: ["8081:8081"]
    depends_on: [kafka-a-1, kafka-a-2, kafka-a-3]

  # ─── Kafka Connect + Debezium ───────────────────────────────────
  kafka-connect:
    image: debezium/connect:2.6
    container_name: c3-connect
    networks: [region-a]
    environment:
      BOOTSTRAP_SERVERS: kafka-a-1:9092,kafka-a-2:9092,kafka-a-3:9092
      GROUP_ID: commerce-connect
      CONFIG_STORAGE_TOPIC: connect-configs
      OFFSET_STORAGE_TOPIC: connect-offsets
      STATUS_STORAGE_TOPIC: connect-status
      CONFIG_STORAGE_REPLICATION_FACTOR: 3
      OFFSET_STORAGE_REPLICATION_FACTOR: 3
      KEY_CONVERTER: io.confluent.connect.avro.AvroConverter
      VALUE_CONVERTER: io.confluent.connect.avro.AvroConverter
      KEY_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081
      VALUE_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081
    ports: ["8083:8083"]
    depends_on: [kafka-a-1, kafka-a-2, kafka-a-3, schema-registry, pg-primary]
    deploy: { resources: { limits: { memory: 2G } } }

  # ─── Elasticsearch ─────────────────────────────────────────────
  elasticsearch:
    image: elasticsearch:8.13.0
    container_name: c3-elasticsearch
    networks: [region-a]
    environment:
      discovery.type: single-node
      xpack.security.enabled: "false"
      ES_JAVA_OPTS: "-Xms1g -Xmx1g"
    volumes: [es_data:/usr/share/elasticsearch/data]
    ports: ["9200:9200"]
    deploy: { resources: { limits: { memory: 2G } } }

  # ─── Kafka UI ──────────────────────────────────────────────────
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: c3-kafka-ui
    networks: [region-a]
    environment:
      KAFKA_CLUSTERS_0_NAME: region-a
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka-a-1:9092,kafka-a-2:9092,kafka-a-3:9092
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
      KAFKA_CLUSTERS_1_NAME: region-b
      KAFKA_CLUSTERS_1_BOOTSTRAPSERVERS: kafka-b-1:9092,kafka-b-2:9092,kafka-b-3:9092
    networks: [region-a, region-b]
    ports: ["8080:8080"]

  # ─── Observability ─────────────────────────────────────────────
  prometheus:
    image: prom/prometheus:latest
    container_name: c3-prometheus
    networks: [region-a]
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - prometheus_data:/prometheus
    command: ['--config.file=/etc/prometheus/prometheus.yml','--storage.tsdb.retention.time=7d']
    ports: ["9090:9090"]

  grafana:
    image: grafana/grafana:latest
    container_name: c3-grafana
    networks: [region-a]
    environment: { GF_SECURITY_ADMIN_PASSWORD: admin }
    volumes: [grafana_data:/var/lib/grafana]
    ports: ["3000:3000"]

  jaeger:
    image: jaegertracing/all-in-one:latest
    container_name: c3-jaeger
    networks: [region-a]
    ports: ["16686:16686","4317:4317"]

  toxiproxy:
    image: ghcr.io/shopify/toxiproxy:2.9.0
    container_name: c3-toxiproxy
    networks: [region-a]
    ports: ["8474:8474","5555:5555"]
```

### 6.3 MirrorMaker 2 Config

**`capstone3/docker/mm2/mm2.properties`:**

```properties
clusters = region-a, region-b

# Region A (source/primary)
region-a.bootstrap.servers = kafka-a-1:9092,kafka-a-2:9092,kafka-a-3:9092

# Region B (destination/DR)
region-b.bootstrap.servers = kafka-b-1:9092,kafka-b-2:9092,kafka-b-3:9092

# Mirror everything from A to B (active-passive)
region-a->region-b.enabled = true
region-a->region-b.topics  = .*
region-a->region-b.groups  = .*

# Replication factor in Region B
replication.factor = 3
checkpoints.topic.replication.factor = 3
heartbeats.topic.replication.factor  = 3
offset-syncs.topic.replication.factor = 3

# Heartbeat / checkpoint frequency
emit.heartbeats.interval.seconds    = 1
emit.checkpoints.interval.seconds   = 5
refresh.topics.interval.seconds     = 10
refresh.groups.interval.seconds     = 10

# Cross-region offset translation (for failover)
sync.group.offsets.enabled = true
sync.group.offsets.interval.seconds = 10
```

---

## 7. Implementation Guide

### 7.1 SagaOrchestrator — Complete State Machine

```java
// SagaOrchestrator.java
@Service
@Slf4j
@Transactional
public class SagaOrchestrator {

    // Step definitions: (stepNumber, name, commandTopic, compensationTopic)
    private static final List<SagaStepDef> STEPS = List.of(
        new SagaStepDef(1, "PAYMENT_RESERVE",    "payment-commands",   "payment-compensations"),
        new SagaStepDef(2, "INVENTORY_RESERVE",  "inventory-commands", "inventory-compensations"),
        new SagaStepDef(3, "FRAUD_CHECK",        "fraud-commands",     null),
        new SagaStepDef(4, "WAREHOUSE_PICK",     "warehouse-commands", "warehouse-compensations"),
        new SagaStepDef(5, "SHIPPING_LABEL",     "shipping-commands",  "shipping-compensations"),
        new SagaStepDef(6, "ORDER_CONFIRM",      "order-commands",     null)
    );

    @Transactional
    public SagaInstance startSaga(UUID orderId, UUID customerId, BigDecimal amount) {
        SagaInstance saga = SagaInstance.builder()
            .orderId(orderId)
            .currentStep(0)
            .sagaState(SagaState.IN_PROGRESS)
            .context(Map.of(
                "customer_id", customerId.toString(),
                "amount",      amount.toString()
            ))
            .timeoutAt(Instant.now().plus(10, ChronoUnit.MINUTES))
            .build();
        sagaRepo.save(saga);

        // Issue first command
        advanceToNextStep(saga, null);
        return saga;
    }

    @KafkaListener(topics = {
        "payment-replies", "inventory-replies", "fraud-replies",
        "warehouse-replies", "shipping-replies", "order-replies"
    }, groupId = "saga-orchestrator")
    public void handleStepReply(ConsumerRecord<String, SagaReply> record) {
        SagaReply reply = record.value();

        // Idempotency: skip if already processed
        if (processedEventRepo.existsByEventIdAndGroup(
                reply.getStepId(), "saga-orchestrator")) {
            log.debug("Duplicate saga reply {} skipped", reply.getStepId());
            return;
        }

        SagaInstance saga = sagaRepo.findByOrderId(reply.getOrderId())
            .orElseThrow(() -> new SagaNotFoundException(reply.getOrderId()));

        if (!reply.isSuccess()) {
            log.warn("Saga {} step {} failed: {}", saga.getSagaId(),
                saga.getCurrentStep(), reply.getFailureReason());
            startCompensation(saga, reply.getFailureReason());
        } else {
            // Merge step result into saga context
            if (reply.getResultContext() != null) {
                saga.getContext().putAll(reply.getResultContext());
            }
            advanceToNextStep(saga, reply);
        }

        processedEventRepo.save(new ProcessedEvent(reply.getStepId(), "saga-orchestrator"));
    }

    private void advanceToNextStep(SagaInstance saga, SagaReply prevReply) {
        int nextStepNum = saga.getCurrentStep() + 1;

        if (nextStepNum > STEPS.size()) {
            saga.setSagaState(SagaState.COMPLETED);
            saga.setCompletedAt(Instant.now());
            sagaRepo.save(saga);
            long durationMs = Duration.between(saga.getCreatedAt(), Instant.now()).toMillis();
            log.info("Saga {} COMPLETED in {}ms (target < 8000ms)",
                saga.getSagaId(), durationMs);
            return;
        }

        saga.setCurrentStep(nextStepNum);
        SagaStepDef stepDef = STEPS.get(nextStepNum - 1);
        UUID idempotencyKey = UUID.randomUUID();

        // Record step attempt
        sagaStepRepo.save(SagaStep.builder()
            .sagaId(saga.getSagaId())
            .stepNumber(nextStepNum)
            .stepName(stepDef.getName())
            .stepState(StepState.PENDING)
            .idempotencyKey(idempotencyKey)
            .startedAt(Instant.now())
            .build());

        // Publish command
        kafkaTemplate.send(stepDef.getCommandTopic(),
            saga.getOrderId().toString(),
            SagaCommand.builder()
                .sagaId(saga.getSagaId())
                .orderId(saga.getOrderId())
                .stepNumber(nextStepNum)
                .stepName(stepDef.getName())
                .idempotencyKey(idempotencyKey)
                .context(saga.getContext())
                .build()
        );

        sagaRepo.save(saga);
        log.info("Saga {} advancing to step {}: {}", saga.getSagaId(),
            nextStepNum, stepDef.getName());
    }

    private void startCompensation(SagaInstance saga, String reason) {
        saga.setSagaState(SagaState.COMPENSATING);
        sagaRepo.save(saga);

        // Emit compensation commands in REVERSE order
        for (int step = saga.getCurrentStep() - 1; step >= 1; step--) {
            SagaStepDef stepDef = STEPS.get(step - 1);
            if (stepDef.getCompensationTopic() == null) continue;

            kafkaTemplate.send(stepDef.getCompensationTopic(),
                saga.getOrderId().toString(),
                CompensationCommand.builder()
                    .sagaId(saga.getSagaId())
                    .orderId(saga.getOrderId())
                    .stepNumber(step)
                    .stepName(stepDef.getName())
                    .reason(reason)
                    .context(saga.getContext())
                    .build()
            );
        }
    }

    // Timeout watchdog: runs every 30 seconds
    @Scheduled(fixedDelay = 30_000)
    @Transactional
    public void timeoutWatchdog() {
        List<SagaInstance> timedOut = sagaRepo
            .findByTimeoutAtBeforeAndSagaState(Instant.now(), SagaState.IN_PROGRESS);

        timedOut.forEach(saga -> {
            log.error("Saga {} TIMED OUT at step {}", saga.getSagaId(), saga.getCurrentStep());
            startCompensation(saga, "TIMEOUT_AT_STEP_" + saga.getCurrentStep());
        });
    }
}
```

### 7.2 OrderService — Atomic Order + Outbox

```java
@Service
@Transactional
public class OrderService {

    public SagaInstance createOrder(CreateOrderRequest req) {
        UUID idempotencyKey = req.getIdempotencyKey();

        // Check idempotency — if order already exists return same saga
        return orderRepo.findByIdempotencyKey(idempotencyKey)
            .map(existing -> sagaRepo.findByOrderId(existing.getOrderId()).orElseThrow())
            .orElseGet(() -> {
                // Atomic: order + outbox in same transaction
                Order order = Order.builder()
                    .customerId(req.getCustomerId())
                    .totalAmount(req.getTotalAmount())
                    .currency(req.getCurrency())
                    .items(req.getItems())
                    .shippingAddr(req.getShippingAddr())
                    .idempotencyKey(idempotencyKey)
                    .status(OrderStatus.CREATED)
                    .build();
                orderRepo.save(order);

                outboxRepo.save(OutboxEvent.builder()
                    .aggregateType("Order")
                    .aggregateId(order.getOrderId())
                    .eventType("OrderCreated")
                    .payload(Map.of(
                        "order_id",       order.getOrderId(),
                        "customer_id",    req.getCustomerId(),
                        "total_amount",   req.getTotalAmount(),
                        "items",          req.getItems()
                    ))
                    .build());

                // Start the saga
                return sagaOrchestrator.startSaga(
                    order.getOrderId(),
                    req.getCustomerId(),
                    req.getTotalAmount()
                );
            });
    }
}
```

---

## 8. Schema Evolution Lab

```bash
# ── Step 1: Set FULL_TRANSITIVE on subject ────────────────────────────
curl -X PUT http://localhost:8081/config/order-created-value \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"compatibility": "FULL_TRANSITIVE"}'

# ── Step 2: Register v1 ───────────────────────────────────────────────
# Baseline: 3 required fields
cat > /tmp/order_v1.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.commerce\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"total_amount\",\"type\":\"double\"}]}"
}
EOF

curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_v1.json

# Deploy v1 consumers — they run continuously during the entire lab

# ── Step 3: Register v2 — add optional field with default ─────────────
# promo_code: optional, default = "" (BACKWARD compatible: old consumers use "")
cat > /tmp/order_v2.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.commerce\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"total_amount\",\"type\":\"double\"},{\"name\":\"promo_code\",\"type\":\"string\",\"default\":\"\"}]}"
}
EOF

curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_v2.json

# ✅ v1 consumers reading v2 messages → use default "" for promo_code
# ✅ v2 consumers reading v1 messages → use default "" for promo_code

# Verify v1 consumer logs show NO ERROR after v2 producer deployed:
docker logs c3-order-consumer-v1 2>&1 | grep -c ERROR
# Expected: 0

# ── Step 4: Try incompatible change (should FAIL) ─────────────────────
# Attempting to rename order_id → id (breaking: aliases required)
cat > /tmp/order_bad.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.commerce\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"total_amount\",\"type\":\"double\"}]}"
}
EOF

curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_bad.json
# ❌ HTTP 409 Conflict — Schema Registry rejects it!
# Evidence: incompatible change caught at registration, NOT at runtime

# ── Step 5: Register v3 — add priority, remove promo_code (had default)
# promo_code removed (it had default → FORWARD compat maintained)
# priority added with default "NORMAL" (BACKWARD compat maintained)
cat > /tmp/order_v3.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.commerce\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"total_amount\",\"type\":\"double\"},{\"name\":\"priority\",\"type\":\"string\",\"default\":\"NORMAL\"}]}"
}
EOF

curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_v3.json

# v1 consumers reading v3 messages → use default "NORMAL" for priority
# v2 consumers reading v3 messages → same
# All versions survive — zero downtime ✅

# ── Step 6: Verify all 3 versions registered ─────────────────────────
curl http://localhost:8081/subjects/order-created-value/versions
# Expected: [1,2,3]

# ── Results ──────────────────────────────────────────────────────────
echo "Schema evolution complete:"
echo "  v1 consumer errors: $(docker logs c3-order-consumer-v1 2>&1 | grep -c ERROR)"
echo "  v2 consumer errors: $(docker logs c3-order-consumer-v2 2>&1 | grep -c ERROR)"
echo "  Expected: 0 errors for both"
```

---

## 9. Chaos Engineering Scenarios

```bash
# ════════════════════════════════════════════════════════════════════
# CHAOS 1: Flash sale — 0 → 50K TPS in 30 seconds
# ════════════════════════════════════════════════════════════════════
cat > capstone3/scripts/flash_sale.js << 'EOF'
import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

export let options = {
  stages: [
    { duration: '30s', target: 5000  },  // ramp 0 → 50K TPS
    { duration: '5m',  target: 5000  },  // sustain 50K TPS
    { duration: '30s', target: 0     },
  ],
  thresholds: {
    http_req_duration: ['p(99)<50'],      // p99 < 50ms
    http_req_failed:   ['<0.01'],         // < 1% errors (oversell = expected)
  },
};

const SKUS = ['PHONE-128GB', 'LAPTOP-16GB', 'TABLET-256GB'];

export default function () {
  const res = http.post(
    'http://localhost:8080/api/orders',
    JSON.stringify({
      customer_id:     uuidv4(),
      total_amount:    Math.floor(Math.random() * 100000) / 100,
      currency:        'INR',
      items:           [{ sku: SKUS[Math.floor(Math.random() * 3)], qty: 1 }],
      idempotency_key: uuidv4(),
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(res, {
    '2xx or 422': (r) => [200, 201, 422].includes(r.status),
    'p99 < 50ms':  (r) => r.timings.duration < 50,
  });
}
EOF

k6 run capstone3/scripts/flash_sale.js \
  --out json=capstone3/results/flash_sale_50k.json

# ════════════════════════════════════════════════════════════════════
# CHAOS 2: Inventory service crash at saga step 3
# ════════════════════════════════════════════════════════════════════
# Start 50 sagas
for i in $(seq 1 50); do
  curl -s -X POST http://localhost:8080/api/orders \
    -H 'Content-Type: application/json' \
    -d "{\"customer_id\":\"$(uuidgen)\",\"total_amount\":100.00,\"currency\":\"INR\",\"items\":[{\"sku\":\"PHONE-128GB\",\"qty\":1}],\"idempotency_key\":\"$(uuidgen)\"}" &
done
wait

# Kill InventorySvc mid-saga
sleep 3
docker stop c3-inventory-svc

# Watch saga orchestrator compensate
sleep 10
docker logs c3-saga-orchestrator 2>&1 | grep -E "COMPENSAT|step 2" | tail -20

# Verify payment holds released
docker exec -it c3-pg-primary psql -U ddia -d commerce \
  -c "SELECT count(*) FROM payment_holds WHERE status = 'HELD';"
# Expected: 0 (all holds released by compensation)

# Restart InventorySvc
docker start c3-inventory-svc

# ════════════════════════════════════════════════════════════════════
# CHAOS 3: Region A Kafka cluster down — verify MirrorMaker 2 lag
# ════════════════════════════════════════════════════════════════════

# Before kill — capture Region A latest offset
A_OFFSET=$(docker exec c3-kafka-a-1 kafka-run-class \
  kafka.tools.GetOffsetShell \
  --broker-list kafka-a-1:9092 --topic order-events --time -1 | \
  awk -F: '{sum+=$3} END {print sum}')

B_OFFSET=$(docker exec c3-kafka-b-1 kafka-run-class \
  kafka.tools.GetOffsetShell \
  --broker-list kafka-b-1:9092 --topic region-a.order-events --time -1 | \
  awk -F: '{sum+=$3} END {print sum}')

echo "Region A: $A_OFFSET  Region B: $B_OFFSET"
echo "Cross-region lag: $((A_OFFSET - B_OFFSET)) messages"

# Kill Region A Kafka
docker stop c3-kafka-a-1 c3-kafka-a-2 c3-kafka-a-3

# Measure: how long for consumer group to failover to Region B
watch -n2 'docker exec c3-kafka-b-1 kafka-consumer-groups \
  --bootstrap-server kafka-b-1:9092 \
  --describe --group order-processor 2>/dev/null | head -10'

# Restart Region A
docker start c3-kafka-a-1 c3-kafka-a-2 c3-kafka-a-3

# ════════════════════════════════════════════════════════════════════
# CHAOS 4: DLQ — inject poison message
# ════════════════════════════════════════════════════════════════════
# Produce malformed message directly (bypasses Avro serialisation)
echo '{"broken":"not-valid-avro"}' | \
  docker exec -i c3-kafka-a-1 \
  kcat -P -b kafka-a-1:9092 -t ddia.lab.orders

# Elasticsearch sink connector should:
# 1. Try to parse the malformed message → fail
# 2. After errors.tolerance=all → route to DLQ topic
# 3. DLQ message has error headers explaining the failure

sleep 60
docker exec -it c3-kafka-a-1 kafka-console-consumer \
  --bootstrap-server kafka-a-1:9092 \
  --topic es-sink-dlq --max-messages 1 \
  --property print.headers=true
# Look for: __connect.errors.exception.message header

# ════════════════════════════════════════════════════════════════════
# CHAOS 5: Saga timeout — no reply from FraudSvc
# ════════════════════════════════════════════════════════════════════
# Temporarily stop FraudSvc
docker stop c3-fraud-svc

# Start a saga — it will wait for fraud-replies
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer_id":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","total_amount":50.00,"currency":"INR","items":[{"sku":"TABLET-256GB","qty":1}],"idempotency_key":"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"}'

# Watchdog runs every 30s — after timeout_at passes:
sleep 35
docker logs c3-saga-orchestrator 2>&1 | grep "TIMED OUT"
# Expected: "Saga <id> TIMED OUT at step 4"
# Compensation should run for steps 1-3

docker start c3-fraud-svc
```

---

## 10. Benchmark Targets & Validation

```bash
# Run full benchmark suite
k6 run capstone3/scripts/flash_sale.js \
  --out json=capstone3/results/benchmark.json

# Saga completion time distribution
docker exec -it c3-pg-primary psql -U ddia -d commerce << 'EOF'
SELECT
    percentile_cont(0.50) WITHIN GROUP (ORDER BY duration_ms) AS p50_ms,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p95_ms,
    percentile_cont(0.99) WITHIN GROUP (ORDER BY duration_ms) AS p99_ms,
    max(duration_ms)                                           AS max_ms,
    count(*)                                                   AS total_sagas
FROM (
    SELECT
        EXTRACT(EPOCH FROM (completed_at - created_at)) * 1000 AS duration_ms
    FROM saga_instances
    WHERE saga_state = 'COMPLETED'
      AND created_at >= now() - INTERVAL '1 hour'
) t;
EOF
```

**Results Template — `capstone3/results/benchmark_results.txt`:**

```
═══════════════════════════════════════════════════════════════
  Capstone 3 — Multi-Region Commerce Benchmark
  Date: Aug 14, 2025
═══════════════════════════════════════════════════════════════
FLASH SALE LOAD TEST:
  Peak TPS:              ___   (target: 50,000)
  p50 API latency:       ___ ms  (target: < 10ms)
  p99 API latency:       ___ ms  (target: < 50ms)
  Error rate:            ___%  (422 = out of stock, not error)

SAGA PERFORMANCE:
  Happy path p50:        ___s   (target: < 8s)
  Happy path p99:        ___s
  Compensation p50:      ___s   (target: < 15s)
  Timeout sagas:         ___   (expect 0 in steady state)

CROSS-REGION REPLICATION:
  MM2 lag (steady):      ___s   (target: < 5s)
  MM2 lag (flash sale):  ___s
  Consumer failover:     ___s   (target: < 60s)

CDC PIPELINE:
  PG commit → ES index:  ___ ms  (target: < 1000ms)
  DLQ quarantine time:   ___s   (target: < 60s)

KAFKA THROUGHPUT:
  Events/min:            ___   (target: 500,000)
  Consumer lag peak:     ___   (target: < 2s)

SCHEMA EVOLUTION:
  v1 consumer errors:    0 ✅ / X ❌
  v2 consumer errors:    0 ✅ / X ❌
  Incompatible schema rejected: YES ✅ / NO ❌
═══════════════════════════════════════════════════════════════
```

---

## 11. Key Tradeoffs

**Orchestrated vs choreographed saga.** With 7 steps and compensation chains, choreography means tracing failures across 7 different Kafka topics and 7 different service logs. Orchestration centralises all saga state in one table — one SQL query shows every saga's current step, completion time, and failure reason. The coupling trade-off is acceptable because the orchestrator is HA (runs behind Patroni) and saga state persists in PostgreSQL.

**MirrorMaker 2 active-passive vs active-active.** Active-active requires conflict resolution when both regions accept writes simultaneously — you need a CRDT or a global ordering service, both of which add enormous complexity. At your scale, active-passive is correct: Region B is read-only, zero conflict resolution needed. Failover is a one-time configuration change: consumers switch bootstrap servers to Region B. Recovery: switch back when Region A is restored.

**FULL_TRANSITIVE compatibility vs FULL.** FULL only enforces compatibility with the immediately previous schema version. FULL_TRANSITIVE enforces compatibility with ALL previous versions. In a rolling deploy, you cannot guarantee all consumers are on the latest version — a consumer pod running v1 must be able to read v3 messages. FULL_TRANSITIVE prevents the subtle class of bugs where v1→v2 is safe, v2→v3 is safe, but v1 cannot read v3 messages.

**Optimistic locking for inventory.** `SELECT FOR UPDATE` (pessimistic) holds a row lock for the full transaction duration — at 50K TPS on a popular SKU, this creates a queue of thousands of transactions waiting for the lock. Optimistic locking (version column) allows all transactions to proceed in parallel; conflicts are detected at commit time and retried. At 50K TPS with ~10% contention per SKU, retries add ~5ms overhead — acceptable versus minutes of lock queuing.

**Saga timeout auto-approve for FraudSvc.** FraudSvc is an ML inference service — p99 latency may spike during model reload or GPU pressure. A 2-second hard timeout prevents a FraudSvc slowdown from blocking the entire saga. The business decision to auto-approve scores below 0.3 is a risk tradeoff: the cost of approving a borderline fraudulent order ($100 typical) is lower than the cost of blocking 1,000 legitimate orders during an ML outage.

---

## 12. Self-Assessment

1. InventorySvc crashes at step 3 of a saga. Steps 1 (payment hold) and 2 (inventory reserve) have already committed. Walk through exactly what the SagaOrchestrator does: which Kafka topics receive messages, in what order, and how does each compensating transaction ensure idempotency?

2. Your flash sale peaks at 45K TPS but stalls there. Grafana shows inventory table lock waits at 80ms p99. What is the root cause, and what are two architectural changes that solve it at different layers?

3. MirrorMaker 2 shows cross-region lag of 8 seconds during a 50K TPS spike, recovering to 2 seconds at steady state. Is this acceptable? What tuning would reduce peak lag?

4. A v2 consumer receives a v3 Avro message. The v3 schema removed `promo_code` (which had a default of "") and added `priority` (default "NORMAL"). Walk through Avro's schema resolution: what does the v2 consumer see for each field?

5. Your saga timeout watchdog fires for 50 sagas simultaneously (mass failure). The compensation commands flood `payment-compensations`. PaymentSvc is overwhelmed. What Spring Kafka configuration limits this, and how do you tune it?

6. Write the SQL to find all sagas that timed out at step 3 in the last 24 hours, grouped by failure reason from the `saga_steps` table.

---

## 13. Deliverables Checklist

- [ ] Flash sale k6 report: 50K TPS, p99 < 50ms
- [ ] Saga happy path: p50 < 8s (from Jaeger trace or PostgreSQL query)
- [ ] Saga compensation: < 15s (one chaos scenario observed and timed)
- [ ] Inventory oversell proof: 0 items sold beyond available stock under concurrent load
- [ ] MirrorMaker 2 lag Grafana screenshot: steady < 5s
- [ ] Consumer failover after Region A kill: < 60s measured
- [ ] Schema evolution: v1 consumer running while v3 messages produced — 0 errors
- [ ] Incompatible schema rejected at Schema Registry (HTTP 409 screenshot)
- [ ] DLQ: poison message quarantined < 60s (topic message screenshot)
- [ ] Saga timeout: watchdog fires, compensation runs (log screenshot)
- [ ] ADR: Orchestration vs Choreography — justified with 7-step complexity argument
- [ ] ADR: MirrorMaker 2 active-passive vs active-active
- [ ] ADR: FULL_TRANSITIVE vs FULL schema compatibility
- [ ] CAP/PACELC table for all components
- [ ] Distributed trace in Jaeger: full 7-step saga visible end-to-end

---

## 14. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.7 pp.354–363 | Atomic Commit and Two-Phase Commit |
| Ch.9 pp.352–373 | Distributed Transactions and Consensus |
| Ch.4 pp.122–127 | Avro schema evolution — writer vs reader schema |
| Ch.11 pp.451–462 | Change Data Capture |

### Deep-Dive Resources

- **"Saga pattern"** — microservices.io/patterns/data/saga.html — Chris Richardson's canonical reference
- **"Orchestration-based saga with Kafka"** — Eventuate Tram Sagas documentation
- **MirrorMaker 2 Operations Guide** — kafka.apache.org/documentation — offset translation, failover
- **Confluent Schema Registry Compatibility Rules** — docs.confluent.io — FULL_TRANSITIVE deep dive
- **"Designing Distributed Systems"** — Brendan Burns — saga, choreography, orchestration patterns
- **"Release It! 2nd Edition"** — Michael Nygard — bulkhead, circuit breaker, timeout patterns for resilience

---

**Commit message:**
`feat(capstone3): multi-region commerce — 7-step saga · MirrorMaker2 · schema evolution v1→v3 · 50K TPS`
