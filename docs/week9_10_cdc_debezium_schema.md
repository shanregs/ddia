# Weeks 9–10 — CDC, Debezium & Schema Evolution

> **Phase 4 | Dates: Jul 12–25 | Target: < 1s CDC delay at 10K writes/sec**
> **DDIA Ch.4 — Encoding & Evolution | Udemy: CDC, Debezium, Outbox, Schema Registry**

---

## Table of Contents

1. [Theory — DDIA Ch.4: Encoding & Evolution](#1-theory--encoding--evolution)
2. [Theory — Debezium Internals](#2-theory--debezium-internals)
3. [Theory — Kafka Connect Internals](#3-theory--kafka-connect-internals)
4. [Theory — Outbox Pattern (Production-Grade)](#4-theory--outbox-pattern)
5. [Infrastructure — Full CDC Stack](#5-infrastructure--full-cdc-stack)
6. [Practice Labs — Week 9](#6-practice-labs--week-9)
7. [Practice Labs — Week 10](#7-practice-labs--week-10)
8. [Spring Boot Integration](#8-spring-boot-integration)
9. [Key Tradeoffs](#9-key-tradeoffs)
10. [Weeks 9–10 Self-Assessment](#10-weeks-910-self-assessment)
11. [Further Reading & External References](#11-further-reading--external-references)

---

## 1. Theory — Encoding & Evolution

### 1.1 Why Schema Matters at Scale

```
┌─────────────────────────────────────────────────────────────────┐
│         JSON vs Avro — Wire Efficiency + Safety                 │
│                                                                 │
│  JSON (no schema enforcement):                                  │
│  {"account_id":"abc-123","amount":1000,"currency":"INR"}       │
│  Wire size: ~60 bytes (field names repeated per message)        │
│  At 10K events/sec: 600 KB/sec minimum                         │
│  Missing field: null silently → business logic error at 3am    │
│  Type change: string → int → silent JSON coercion              │
│                                                                 │
│  Avro (schema-enforced, binary):                                │
│  Wire format: [0x00][schema_id: 4 bytes][avro payload]         │
│  Schema stored ONCE in Schema Registry                          │
│  Wire size: ~20 bytes for same record (field names absent)      │
│  At 10K events/sec: 200 KB/sec (3× less bandwidth)             │
│  Missing required field: SerializationException at producer     │
│  Wrong type: caught at schema registration — not runtime        │
│                                                                 │
│  Protobuf:                                                      │
│  Even more compact than Avro (varint encoding)                  │
│  Stronger IDL: required vs optional explicit                    │
│  Google standard; Avro is Kafka/Hadoop community standard       │
│  Choose Avro if on Confluent stack; Protobuf if on gRPC stack  │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 Avro Schema Evolution Rules

```
┌──────────────────────────────────────────────────────────────────┐
│              Avro Schema Evolution — Safe Changes                │
│                                                                  │
│  v1 OrderCreated schema:                                         │
│  {                                                               │
│    "type": "record",                                             │
│    "name": "OrderCreated",                                       │
│    "namespace": "com.ddia.events",                              │
│    "fields": [                                                   │
│      {"name": "order_id",    "type": "string"},                 │
│      {"name": "customer_id", "type": "string"},                 │
│      {"name": "amount",      "type": "double"}                  │
│    ]                                                             │
│  }                                                               │
│                                                                  │
│  v2 (BACKWARD compatible — add optional field with default):     │
│  + {"name": "currency_code", "type": "string", "default": "INR"}│
│  Old consumers (reading v2 messages): use default "INR"         │
│  New consumers (reading v1 messages): use default "INR"         │
│  ✅ BACKWARD: new schema can read old messages                  │
│                                                                  │
│  v3 (FORWARD compatible — remove field that has default):        │
│  - Remove "currency_code" (it had a default so removal is safe) │
│  Old consumers (reading v3 messages): use their default         │
│  New consumers: don't need the field                            │
│  ✅ FORWARD: old schema can read new messages                   │
│                                                                  │
│  FULL_TRANSITIVE (both directions, ALL previous versions):       │
│  Every new schema must be B+F compatible with ALL prior schemas │
│  Use for Capstone 3 — ensures zero-downtime rolling deploys     │
│                                                                  │
│  NEVER safe to:                                                  │
│  ✗ Add required field without default                           │
│  ✗ Change field type (string → int)                             │
│  ✗ Rename field (use "aliases" array instead)                   │
│  ✗ Remove field that has no default                             │
└──────────────────────────────────────────────────────────────────┘
```

---

## 2. Theory — Debezium Internals

### 2.1 WAL → pgoutput → Debezium Flow

```
┌──────────────────────────────────────────────────────────────────┐
│              Debezium PostgreSQL Connector Architecture          │
│                                                                  │
│  PostgreSQL Primary:                                             │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  WAL (wal_level=logical)                                   │ │
│  │  ├── pgoutput logical decoding plugin                      │ │
│  │  │   Decodes WAL binary → logical row changes             │ │
│  │  ├── Replication slot: debezium_slot                       │ │
│  │  │   Prevents WAL deletion until slot consumer catches up │ │
│  │  └── Publication: CREATE PUBLICATION dbz_pub FOR TABLE ..  │ │
│  └───────────────────────────┬────────────────────────────────┘ │
│                              │  Streaming replication protocol  │
│  ┌───────────────────────────▼────────────────────────────────┐ │
│  │  Debezium Connector (Kafka Connect worker)                 │ │
│  │  ├── Reads WAL via replication protocol                    │ │
│  │  ├── Transforms logical events → CDC envelope format       │ │
│  │  ├── Serializes with Avro (Schema Registry)                │ │
│  │  └── Publishes to Kafka topic: ddia.lab.orders            │ │
│  └───────────────────────────┬────────────────────────────────┘ │
│                              │                                   │
│  ┌───────────────────────────▼────────────────────────────────┐ │
│  │  Kafka Topic: ddia.lab.orders                              │ │
│  │  Key: {"schema_id":1,"payload":{"order_id":"abc"}}         │ │
│  │  Value: {"before": {...}, "after": {...}, "op": "u",       │ │
│  │          "source": {"lsn": "0/3A2F00", "ts_ms": 123...}} │ │
│  └───────────────────────────┬────────────────────────────────┘ │
│                              │                                   │
│  Consumers: ElasticSearch    │    ClickHouse     Read Model DB   │
│  Sink connector  ←───────────┘──────────────────────────────── │
└──────────────────────────────────────────────────────────────────┘
```

### 2.2 CDC Event Envelope

```json
{
  "schema": { ... },
  "payload": {
    "before": {
      "order_id": "abc-123",
      "status": "PENDING",
      "amount": 1000.00
    },
    "after": {
      "order_id": "abc-123",
      "status": "COMPLETED",
      "amount": 1000.00
    },
    "source": {
      "version": "2.6.0.Final",
      "connector": "postgresql",
      "name": "ddia",
      "ts_ms": 1720000000000,
      "snapshot": "false",
      "db": "ddia",
      "schema": "lab",
      "table": "orders",
      "txId": 502,
      "lsn": 4050001234,
      "xmin": null
    },
    "op": "u",
    "ts_ms": 1720000000100
  }
}
```

```
op values:
  c = INSERT (create)
  u = UPDATE
  d = DELETE  → before is set, after is null
  r = READ    (snapshot)
  t = TRUNCATE
```

### 2.3 Snapshot Modes

```
┌─────────────────────────────────────────────────────────────────┐
│              Debezium Snapshot Modes                            │
│                                                                 │
│  initial (default):                                             │
│  On first connector start: snapshot all existing rows          │
│  Then switch to streaming WAL changes                          │
│  Use for: initial migration from existing database             │
│  Risk: snapshot of large table takes time; WAL accumulates     │
│                                                                 │
│  never:                                                         │
│  Skip snapshot; start streaming from current WAL position      │
│  Use for: tables created specifically for CDC (no backfill)    │
│  Risk: consumers miss all pre-connector data                   │
│                                                                 │
│  when_needed:                                                   │
│  Snapshot only if connector lost its replication slot           │
│  Use for: recovery after slot is dropped                       │
│                                                                 │
│  always:                                                        │
│  Full snapshot every restart (avoid unless required)           │
│  Use for: reference tables that rarely change                  │
└─────────────────────────────────────────────────────────────────┘
```

### 2.4 Heartbeat Events — Critical for WAL Retention

```
┌─────────────────────────────────────────────────────────────────┐
│              Why Heartbeat Events Are Mandatory                 │
│                                                                 │
│  Problem: If Debezium monitors table X, but table Y has WAL     │
│  activity and X is idle → WAL slot doesn't advance             │
│  → WAL accumulates on primary → disk fills → primary crashes   │
│                                                                 │
│  Heartbeat solution:                                            │
│  heartbeat.interval.ms = 1000                                  │
│  Debezium writes a dummy row to a heartbeat table every 1s     │
│  → Generates WAL activity even when monitored tables idle      │
│  → Slot advances → WAL segments can be recycled               │
│                                                                 │
│  Setup:                                                         │
│  CREATE TABLE heartbeat (id INT PRIMARY KEY, ts TIMESTAMPTZ);  │
│  INSERT INTO heartbeat VALUES (1, now());                       │
│  → Debezium updates this row periodically                      │
│                                                                 │
│  Monitor slot lag:                                              │
│  SELECT                                                         │
│      slot_name,                                                 │
│      pg_size_pretty(                                            │
│          pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)   │
│      ) AS slot_lag                                             │
│  FROM pg_replication_slots;                                     │
│  Alert if slot_lag > 1GB                                       │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Theory — Kafka Connect Internals

### 3.1 Connect Worker Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│              Kafka Connect — Distributed Mode                    │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │  Connect Worker 1 (port 8083)                           │   │
│  │  ├── Debezium source connector (tasks.max=1)             │   │
│  │  │   Task 0: reads WAL, publishes to Kafka              │   │
│  │  └── ElasticSearch sink connector (tasks.max=4)          │   │
│  │       Task 0: consumes partitions 0-11 → ES             │   │
│  └──────────────────────────────────────────────────────────┘   │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │  Connect Worker 2 (port 8084)                           │   │
│  │  └── ElasticSearch sink connector (shared)               │   │
│  │       Task 1: consumes partitions 12-23 → ES            │   │
│  │       Task 2: consumes partitions 24-35 → ES            │   │
│  │       Task 3: consumes partitions 36-47 → ES            │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
│  Connect internal topics (RF=3, all share Kafka cluster):        │
│  connect-offsets:  source connector WAL position                 │
│  connect-configs:  connector configurations                      │
│  connect-status:   task health status                            │
│                                                                  │
│  SMT (Single Message Transform) — applied per record:            │
│  ├── MaskField: redact PII (card numbers, SSN)                   │
│  ├── ExtractField: pull nested field to top level                │
│  ├── TimestampConverter: format timestamps                       │
│  └── Filter: drop tombstone or heartbeat events                  │
│                                                                  │
│  DLQ (Dead Letter Queue):                                        │
│  Sink connector failure → route to errors.deadletterqueue.topic  │
│  Enables: inspect failed records, fix + replay                   │
└──────────────────────────────────────────────────────────────────┘
```

---

## 4. Theory — Outbox Pattern

### 4.1 The Dual-Write Problem

```
┌──────────────────────────────────────────────────────────────────┐
│              Why Dual-Write Fails                                │
│                                                                  │
│  Naive approach (WRONG):                                         │
│  BEGIN;                                                          │
│    INSERT INTO orders VALUES (...);     ← Step 1: DB write      │
│  COMMIT;                                                         │
│    kafkaTemplate.send("orders", event); ← Step 2: Kafka publish │
│                                                                  │
│  Failure scenarios:                                              │
│  ├── Crash between step 1 and 2:                                 │
│  │   DB has the order, Kafka doesn't → downstream never knows   │
│  ├── Kafka unavailable at step 2:                                │
│  │   DB committed, event lost → data divergence                 │
│  └── Step 2 fails + retry succeeds → duplicate Kafka event      │
│                                                                  │
│  Transactional Outbox (CORRECT):                                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │  BEGIN;                                                    │ │
│  │    INSERT INTO orders VALUES (...);      ← business entity │ │
│  │    INSERT INTO outbox_events VALUES (    ← event record   │ │
│  │      event_id, 'OrderCreated', payload); ← same txn       │ │
│  │  COMMIT;   ← atomic: both or neither                       │ │
│  │                                                            │ │
│  │  Debezium watches outbox_events via WAL                    │ │
│  │  → CDC event flows to Kafka                                │ │
│  │  → At-least-once delivery (consumer deduplicates)          │ │
│  │                                                            │ │
│  │  Guarantee: if DB commit succeeds, event WILL reach Kafka  │ │
│  │  (Debezium will retry until slot advances)                  │ │
│  └────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

### 4.2 Production Outbox Schema

```sql
CREATE TABLE lab.outbox_events (
    event_id        UUID        NOT NULL DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50) NOT NULL,   -- 'Order', 'Payment'
    aggregate_id    UUID        NOT NULL,
    event_type      VARCHAR(100) NOT NULL,  -- 'OrderCreated', 'PaymentDebited'
    payload         JSONB       NOT NULL,
    headers         JSONB,                  -- trace_id, correlation_id
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ,
    retry_count     INT         NOT NULL DEFAULT 0,
    PRIMARY KEY (event_id)
) PARTITION BY RANGE (created_at);

-- Pruning: outbox rows only needed until Debezium reads them
-- Create partial index for Debezium WAL position tracking
CREATE INDEX idx_outbox_pending ON lab.outbox_events(created_at)
    WHERE status = 'PENDING';

-- Debezium publication: only outbox table (not full DB)
CREATE PUBLICATION debezium_pub FOR TABLE lab.outbox_events;

-- TTL pruning: delete published events older than 7 days
-- (Scheduled job, not Debezium concern)
DELETE FROM lab.outbox_events
WHERE status = 'PUBLISHED'
  AND published_at < now() - INTERVAL '7 days';
```

---

## 5. Infrastructure — Full CDC Stack

### 5.1 Docker Compose — CDC Pipeline

```yaml
# C:\ddia-study\week9\docker\docker-compose.yml
version: '3.9'

networks:
  cdc-net:
    driver: bridge

volumes:
  pg_data: es_data: kafka1_data: kafka2_data: kafka3_data:
  connect_data: schema_registry_data: grafana_data:

services:

  postgres:
    image: postgres:16
    container_name: pg-cdc
    networks: [cdc-net]
    environment:
      POSTGRES_USER: ddia
      POSTGRES_PASSWORD: ddia_secret
      POSTGRES_DB: ddia
    command: >
      postgres
        -c wal_level=logical
        -c max_replication_slots=10
        -c max_wal_senders=10
        -c shared_buffers=2GB
        -c track_commit_timestamp=on
    volumes:
      - pg_data:/var/lib/postgresql/data
      - ./init-scripts:/docker-entrypoint-initdb.d
    ports: ["5432:5432"]
    deploy:
      resources:
        limits:
          memory: 6G

  kafka-1:
    image: confluentinc/cp-kafka:7.6.0
    container_name: kafka-cdc-1
    networks: [cdc-net]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-1:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CDCCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 24
    volumes: [kafka1_data:/var/lib/kafka/data]
    ports: ["9092:9092"]
    deploy: { resources: { limits: { memory: 3G } } }

  kafka-2:
    image: confluentinc/cp-kafka:7.6.0
    container_name: kafka-cdc-2
    networks: [cdc-net]
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-2:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CDCCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka2_data:/var/lib/kafka/data]
    ports: ["9093:9092"]
    deploy: { resources: { limits: { memory: 3G } } }

  kafka-3:
    image: confluentinc/cp-kafka:7.6.0
    container_name: kafka-cdc-3
    networks: [cdc-net]
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-3:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'CDCCluster001'
      KAFKA_LOG_DIRS: '/var/lib/kafka/data'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
    volumes: [kafka3_data:/var/lib/kafka/data]
    ports: ["9094:9092"]
    deploy: { resources: { limits: { memory: 3G } } }

  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.0
    container_name: schema-registry
    networks: [cdc-net]
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: 'kafka-1:9092,kafka-2:9092,kafka-3:9092'
      SCHEMA_REGISTRY_LISTENERS: 'http://0.0.0.0:8081'
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 3
    ports: ["8081:8081"]

  kafka-connect:
    image: debezium/connect:2.6
    container_name: kafka-connect
    networks: [cdc-net]
    environment:
      BOOTSTRAP_SERVERS: kafka-1:9092,kafka-2:9092,kafka-3:9092
      GROUP_ID: connect-cluster
      CONFIG_STORAGE_TOPIC: connect-configs
      OFFSET_STORAGE_TOPIC: connect-offsets
      STATUS_STORAGE_TOPIC: connect-status
      CONFIG_STORAGE_REPLICATION_FACTOR: 3
      OFFSET_STORAGE_REPLICATION_FACTOR: 3
      STATUS_STORAGE_REPLICATION_FACTOR: 3
      # Schema Registry for Avro
      KEY_CONVERTER: io.confluent.connect.avro.AvroConverter
      VALUE_CONVERTER: io.confluent.connect.avro.AvroConverter
      KEY_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081
      VALUE_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081
      # Elastic sink connector plugin
      CONNECT_PLUGIN_PATH: /kafka/connect,/debezium-plugins
    volumes:
      - connect_data:/kafka/connect
    ports:
      - "8083:8083"
    depends_on: [kafka-1, kafka-2, kafka-3, schema-registry, postgres]
    deploy: { resources: { limits: { memory: 2G } } }

  elasticsearch:
    image: elasticsearch:8.13.0
    container_name: elasticsearch
    networks: [cdc-net]
    environment:
      discovery.type: single-node
      xpack.security.enabled: "false"
      ES_JAVA_OPTS: "-Xms1g -Xmx1g"
    volumes: [es_data:/usr/share/elasticsearch/data]
    ports: ["9200:9200"]
    deploy: { resources: { limits: { memory: 2G } } }

  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    networks: [cdc-net]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
    ports: ["3000:3000"]
    deploy: { resources: { limits: { memory: 512M } } }
```

### 5.2 CDC Pipeline Topology Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│              CDC Pipeline — End to End                           │
│                                                                  │
│  ┌──────────────┐                                                │
│  │  Spring Boot │  INSERT/UPDATE/DELETE on lab.orders           │
│  │  Service     │  INSERT into lab.outbox_events (same txn)     │
│  └──────┬───────┘                                                │
│         │  JDBC                                                  │
│  ┌──────▼───────────────────────────────────────────────────┐   │
│  │  PostgreSQL 16 (wal_level=logical)                       │   │
│  │  Publication: debezium_pub (outbox_events, orders)       │   │
│  │  Replication Slot: debezium_slot                         │   │
│  │  WAL: [INSERT outbox][UPDATE order][COMMIT]              │   │
│  └──────┬───────────────────────────────────────────────────┘   │
│         │  pgoutput streaming replication                       │
│  ┌──────▼───────────────────────────────────────────────────┐   │
│  │  Debezium Connector (in Kafka Connect worker)            │   │
│  │  Reads WAL → decodes → SMT (mask PII) → Avro serialize   │   │
│  │  Publishes to: ddia.lab.outbox_events                    │   │
│  │              + ddia.lab.orders                           │   │
│  └──────┬───────────────────────────────────────────────────┘   │
│         │                                                        │
│  ┌──────▼──────────────────┐  ┌──────────────────────────────┐  │
│  │  Kafka (3 brokers,      │  │  Schema Registry             │  │
│  │  RF=3, 24 partitions)   │  │  Avro schemas v1,v2,v3      │  │
│  │  Topic: ddia.lab.orders │  │  FULL_TRANSITIVE compat      │  │
│  └──────┬──────────────────┘  └──────────────────────────────┘  │
│         │                                                        │
│    ┌────┴──────────┬─────────────────────┐                      │
│    ▼               ▼                     ▼                      │
│  ┌────────┐  ┌──────────────┐  ┌─────────────────┐             │
│  │ Read   │  │Elasticsearch │  │  Kafka Streams  │             │
│  │ Model  │  │Sink Connector│  │  (enrichment)   │             │
│  │ DB     │  │< 1s delay    │  │                 │             │
│  └────────┘  └──────────────┘  └─────────────────┘             │
└──────────────────────────────────────────────────────────────────┘
```

---

## 6. Practice Labs — Week 9

### Lab 9.1 — Schema Registry & Avro Evolution (Day 1 — Jul 12)

```bash
# ① Register v1 schema
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"}]}"
  }'

# ② Set FULL_TRANSITIVE compatibility for this subject
curl -X PUT http://localhost:8081/config/order-created-value \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"compatibility": "FULL_TRANSITIVE"}'

# ③ Register v2 — add optional field with default (BACKWARD compatible)
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"},{\"name\":\"currency_code\",\"type\":\"string\",\"default\":\"INR\"}]}"
  }'

# ④ Verify v2 is compatible
curl http://localhost:8081/subjects/order-created-value/versions/latest

# ⑤ Try to register INCOMPATIBLE schema — should fail
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"int\"}]}"
  }'
# Expected: HTTP 409 Conflict — incompatible schema rejected ✅

# ⑥ Register v3 — safely remove field that had a default
# (Remove currency_code — it had default "INR" so FORWARD compat maintained)
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"},{\"name\":\"priority\",\"type\":\"string\",\"default\":\"NORMAL\"}]}"
  }'

# ⑦ List all versions
curl http://localhost:8081/subjects/order-created-value/versions
```

### Lab 9.2 — Deploy Debezium PostgreSQL Connector (Day 2 — Jul 14)

```bash
# ① Setup PostgreSQL for Debezium
docker exec -it pg-cdc psql -U ddia -d ddia << 'EOF'
-- Create publication for CDC
CREATE PUBLICATION debezium_pub FOR TABLE lab.outbox_events, lab.orders;

-- Create heartbeat table
CREATE TABLE lab.heartbeat (id INT PRIMARY KEY DEFAULT 1, ts TIMESTAMPTZ DEFAULT now());
INSERT INTO lab.heartbeat VALUES (1, now());

-- Verify
SELECT * FROM pg_publication WHERE pubname = 'debezium_pub';
EOF

# ② Register Debezium connector
curl -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "pg-source-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "pg-cdc",
      "database.port": "5432",
      "database.user": "ddia",
      "database.password": "ddia_secret",
      "database.dbname": "ddia",
      "database.server.name": "ddia",
      "plugin.name": "pgoutput",
      "publication.name": "debezium_pub",
      "slot.name": "debezium_slot",
      "snapshot.mode": "initial",
      "table.include.list": "lab.orders,lab.outbox_events",
      "heartbeat.interval.ms": "1000",
      "heartbeat.action.query": "UPDATE lab.heartbeat SET ts=now() WHERE id=1",
      "key.converter": "io.confluent.connect.avro.AvroConverter",
      "key.converter.schema.registry.url": "http://schema-registry:8081",
      "value.converter": "io.confluent.connect.avro.AvroConverter",
      "value.converter.schema.registry.url": "http://schema-registry:8081",
      "transforms": "maskPII",
      "transforms.maskPII.type": "org.apache.kafka.connect.transforms.MaskField$Value",
      "transforms.maskPII.fields": "email,card_number",
      "decimal.handling.mode": "double",
      "time.precision.mode": "connect"
    }
  }'

# ③ Verify connector status
curl http://localhost:8083/connectors/pg-source-connector/status | python3 -m json.tool

# ④ Check replication slot created
docker exec -it pg-cdc psql -U ddia -d ddia \
  -c "SELECT slot_name, plugin, active, restart_lsn FROM pg_replication_slots;"

# ⑤ Insert test data and observe CDC event in Kafka
docker exec -it pg-cdc psql -U ddia -d ddia -c "
INSERT INTO lab.orders (customer_id, amount, status)
VALUES (gen_random_uuid(), 999.99, 'PENDING');
"

# Consume from Kafka CDC topic
docker exec -it kafka-cdc-1 \
  kafka-console-consumer \
  --bootstrap-server kafka-1:9092 \
  --topic ddia.lab.orders \
  --from-beginning \
  --max-messages 1 \
  --property print.key=true
```

### Lab 9.3 — Outbox Pattern Implementation (Day 4 — Jul 18)

```sql
-- Full production outbox setup
docker exec -it pg-cdc psql -U ddia -d ddia

-- Outbox table with retry tracking
CREATE TABLE lab.outbox_events (
    event_id        UUID        NOT NULL DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50) NOT NULL,
    aggregate_id    UUID        NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         JSONB       NOT NULL,
    headers         JSONB,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ,
    retry_count     INT         NOT NULL DEFAULT 0,
    PRIMARY KEY (event_id)
);

-- Ensure Debezium publication includes outbox
ALTER PUBLICATION debezium_pub ADD TABLE lab.outbox_events;

-- Simulate atomic order + outbox insert
BEGIN;
WITH new_order AS (
    INSERT INTO lab.orders (customer_id, amount, status)
    VALUES (gen_random_uuid(), 1500.00, 'PENDING')
    RETURNING order_id, customer_id, amount, status, created_at
)
INSERT INTO lab.outbox_events
    (aggregate_type, aggregate_id, event_type, payload)
SELECT
    'Order',
    order_id,
    'OrderCreated',
    jsonb_build_object(
        'order_id',     order_id,
        'customer_id',  customer_id,
        'amount',       amount,
        'status',       status,
        'created_at',   created_at
    )
FROM new_order;
COMMIT;

-- Verify atomicity: both rows in same transaction
SELECT xmin FROM lab.orders ORDER BY created_at DESC LIMIT 1;
SELECT xmin FROM lab.outbox_events ORDER BY created_at DESC LIMIT 1;
-- Both xmin values must be the same (same transaction)
```

---

## 7. Practice Labs — Week 10

### Lab 10.1 — End-to-End CDC Pipeline (Jul 19)

```bash
# ① Deploy Elasticsearch sink connector
curl -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "es-sink-connector",
    "config": {
      "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
      "tasks.max": "4",
      "topics": "ddia.lab.orders",
      "connection.url": "http://elasticsearch:9200",
      "type.name": "_doc",
      "key.ignore": "false",
      "schema.ignore": "false",
      "key.converter": "io.confluent.connect.avro.AvroConverter",
      "key.converter.schema.registry.url": "http://schema-registry:8081",
      "value.converter": "io.confluent.connect.avro.AvroConverter",
      "value.converter.schema.registry.url": "http://schema-registry:8081",
      "errors.tolerance": "all",
      "errors.deadletterqueue.topic.name": "es-sink-dlq",
      "errors.deadletterqueue.topic.replication.factor": "3",
      "errors.deadletterqueue.context.headers.enable": "true"
    }
  }'

# ② Measure end-to-end latency (PG commit → ES indexed)
# Insert a row with a traceable timestamp
TRACE_TS=$(date +%s%N)  # nanoseconds
docker exec -it pg-cdc psql -U ddia -d ddia -c "
INSERT INTO lab.orders (customer_id, amount, status, metadata)
VALUES (gen_random_uuid(), 42.00, 'PENDING',
        jsonb_build_object('trace_ts', $TRACE_TS));"

# Poll Elasticsearch until document appears
while true; do
  RESULT=$(curl -s "http://localhost:9200/ddia.lab.orders/_search?q=metadata.trace_ts:$TRACE_TS" | \
           python3 -c "import sys,json; d=json.load(sys.stdin); print(d['hits']['total']['value'])")
  if [ "$RESULT" -gt "0" ]; then
    NOW=$(date +%s%N)
    LAG_MS=$(( (NOW - TRACE_TS) / 1000000 ))
    echo "CDC latency: ${LAG_MS}ms"  # target < 1000ms
    break
  fi
  sleep 0.1
done

# ③ Chaos: Kill Debezium connector mid-stream
curl -X DELETE http://localhost:8083/connectors/pg-source-connector

# Generate 1000 writes while connector is down
docker exec -it pg-cdc pgbench -U ddia -d ddia \
  -c 20 -j 4 -T 30

# Restart connector — verify no gap (replication slot preserved WAL)
curl -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d @connector-config.json

# Verify all 1000 rows eventually appear in ES
curl "http://localhost:9200/ddia.lab.orders/_count"
```

### Lab 10.2 — Phase 4 Chaos Benchmark (Jul 21)

```bash
# ① Sustained CDC load: 10K writes/sec for 5 minutes
docker exec -it pg-cdc pgbench -U ddia -d ddia \
  -c 200 -j 8 -T 300 \
  -f /tmp/outbox_bench.sql \
  2>&1 | tee /tmp/phase4_benchmark.txt

# ② Monitor CDC lag live
watch -n1 'docker exec pg-cdc psql -U ddia -d ddia \
  -t -c "SELECT pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots WHERE slot_name='"'"'debezium_slot'"'"';"'

# ③ Phase 4 results
cat > C:\ddia-study\week10\results\phase4_benchmark.txt << 'EOF'
Phase 4 CDC Benchmark — Jul 21 2025
=====================================
PG write throughput:     ___ writes/sec (target: 10K)
CDC delay (steady):      ___ ms  (target: < 1s)
CDC delay (peak):        ___ ms
Slot WAL accumulation:   ___ MB  (target: < 100MB)
Debezium recovery after crash: ___ seconds
ES documents indexed:    ___ (must match PG row count)
Schema evolution:        v1 → v2 → v3 ✅ (no consumer downtime)
EOF
```

---

## 8. Spring Boot Integration

### 8.1 Avro Producer with Schema Registry

```java
// OrderCreatedEvent.avsc (placed in src/main/avro/)
// Avro Maven plugin generates OrderCreatedEvent.java at build time

// OrderEventPublisher.java
@Service
@Slf4j
public class OrderEventPublisher {

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    @Transactional("chainedTransactionManager")
    public void publishOrderCreated(Order order) {
        // Step 1: write outbox (in same PostgreSQL transaction as order)
        outboxRepo.save(OutboxEvent.builder()
            .aggregateType("Order")
            .aggregateId(order.getOrderId())
            .eventType("OrderCreated")
            .payload(objectMapper.valueToTree(order))
            .build());

        // Step 2: Debezium reads outbox from WAL — no direct Kafka call here
        // This is the pure WAL-based outbox — Debezium handles Kafka publish
        log.info("Order {} committed with outbox event", order.getOrderId());
    }
}

// IdempotentOrderConsumer.java — handles CDC events from Kafka
@Service
@Slf4j
public class IdempotentOrderConsumer {

    @KafkaListener(
        topics = "ddia.lab.outbox_events",
        groupId = "order-read-model",
        containerFactory = "kafkaListenerContainerFactory"
    )
    @Transactional
    public void consume(ConsumerRecord<String, GenericRecord> record) {
        GenericRecord payload = record.value();
        String eventId = payload.get("event_id").toString();

        // Idempotency check — deduplicate by event_id
        if (processedEventRepo.existsById(eventId)) {
            log.debug("Duplicate event {} skipped", eventId);
            return;  // idempotent: safe to skip
        }

        // Process the event
        String eventType = payload.get("event_type").toString();
        switch (eventType) {
            case "OrderCreated" -> handleOrderCreated(payload);
            case "PaymentDebited" -> handlePaymentDebited(payload);
            default -> log.warn("Unknown event type: {}", eventType);
        }

        // Mark as processed
        processedEventRepo.save(new ProcessedEvent(eventId, Instant.now()));
    }
}
```

---

## 9. Key Tradeoffs

**WAL-based outbox vs polling outbox.** Polling outbox (scheduler reads PENDING rows) adds latency (polling interval = minimum CDC delay) and creates database load. WAL-based outbox (Debezium reads WAL directly) has sub-second latency and zero additional DB load. WAL-based wins on every axis except operational complexity (Debezium + replication slot management).

**Replication slot vs WAL accumulation risk.** A replication slot prevents WAL deletion. If Debezium crashes and its slot is not consumed, WAL grows indefinitely — primary disk fills — database crashes. Mitigations: `max_slot_wal_keep_size = 10GB` (PostgreSQL 13+), alert when slot lag > 1GB, drop slot automatically after N hours of inactivity (circuit breaker pattern).

**Snapshot mode selection.** `initial` snapshot is safe for bootstrapping but locks the snapshot table during the process on older PostgreSQL versions. For a 100M-row table, snapshot takes hours — WAL accumulates during this time. Alternative: pre-populate read model separately, use `never` snapshot mode, and accept a brief window of stale data. For Capstone 3 Elasticsearch sync, `initial` is correct (orders table is the source of truth).

**FULL_TRANSITIVE vs FULL compatibility.** FULL only requires compatibility with the immediately previous version. FULL_TRANSITIVE requires compatibility with ALL previous versions. In a real system, you cannot guarantee all consumers are on the latest version. A consumer running v1 schema must be able to read v3 messages — this requires FULL_TRANSITIVE. The extra constraint is worth it: it prevents subtle evolution bugs that only surface months later.

**Debezium SMT vs stream processor for transformation.** SMT (Single Message Transform) runs in the connector worker — simple, no external dependencies. Kafka Streams processor runs as a separate application — can do stateful enrichment, joins. Use SMT for: masking PII, routing by table name, simple field renaming. Use Streams for: joining CDC events with other topics, aggregations, complex business logic.

---

## 10. Weeks 9–10 Self-Assessment

1. You add a new required field `region` (no default) to the `OrderCreated` Avro schema registered as v3. The Schema Registry returns HTTP 409. Explain why, and how you make this change safely.

2. Debezium is running and the replication slot shows 8GB WAL lag. Debezium logs show it's healthy. What are the two most likely causes? What is the immediate mitigation? What configuration prevents this?

3. An order is inserted in PostgreSQL and the outbox event is committed. Debezium connector crashes 50ms later (before publishing to Kafka). Does the event get published when Debezium restarts? Why? What PostgreSQL feature makes this possible?

4. Your Elasticsearch sink connector has `errors.tolerance=all` and `errors.deadletterqueue.topic.name=es-sink-dlq`. Ten messages fail with a mapping conflict error. Describe the complete flow: where do the failed messages go, what information is stored, how do you fix and replay them?

5. You run `SELECT count(*) FROM lab.orders` = 500,000. Then you count documents in Elasticsearch: 499,987. CDC delay is < 1s in steady state. What are the three most likely explanations for the 13-document gap?

6. Walk through the exactly-once delivery guarantee of the WAL-based outbox. Is it truly exactly-once? If not, what guarantee does it provide, and how does the consumer make it effectively exactly-once?

---

## 11. Further Reading & External References

### DDIA Sections

| Pages | Topic |
|---|---|
| Ch.4 pp.111–139 | Full encoding chapter — Avro, Protobuf, schema evolution |
| Ch.4 pp.122–127 | Avro in detail — schema resolution, writer vs reader schema |
| Ch.11 pp.451–462 | CDC and event sourcing |

### Deep-Dive Resources

- **Debezium PostgreSQL Connector Documentation** — debezium.io/documentation/reference/stable/connectors/postgresql.html
- **"Building a Scalable, Consistent, Reliable Transactional Outbox"** — Gunnar Morling (morling.dev) — the definitive outbox article
- **Confluent Schema Registry Documentation** — docs.confluent.io/platform/current/schema-registry
- **"Avro Schema Evolution"** — avro.apache.org/docs/current/spec — compatibility matrix
- **"Change Data Capture with Debezium"** — Thorben Janssen (thoughts-on-java.org) — practical walkthrough
- **Elasticsearch Sink Connector docs** — docs.confluent.io/kafka-connectors/elasticsearch/current

### Phase 5 Preview

Weeks 11–12 are **Advanced Capstone Projects**. Three full production-grade distributed systems will be built and chaos-tested. Capstone 4 is a **Real-Time Collaborative Document Platform** (replacing IoT) — multi-user concurrent editing with CRDT-based conflict resolution, operational transforms, Kafka-backed event sourcing for document history, and PostgreSQL JSONB for document state. Full details in the capstone files.
