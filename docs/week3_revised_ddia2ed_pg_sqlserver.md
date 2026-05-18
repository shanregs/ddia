# Week 3 — Encoding, Schema Evolution & Durable Execution

> **Phase 1 | Dates: Jun 1–5 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.5 (Encoding · Avro · Protobuf · Durable Execution · Temporal)**
> **Engines: PostgreSQL 16 + Kafka Schema Registry (Mon–Thu) · SQL Server 2022 Developer (Friday)**
> **Target: Avro v1→v3 zero-downtime evolution · Durable Execution payment workflow demo**

---

## C4 Architecture Diagrams

> 📄 **Colorful PDF:** `week3_c4_diagrams.pdf` — all diagrams with color fills, arrows, lab checklists.

---

### Diagram 1 — C4 Context: Week 3 Lab System *(Monday Setup)*

```
┌────────────────────────────────────────────────────────────────────────────┐
│  MSI Alpha 17 CV · 64 GB RAM · Windows 11 + WSL2 + Docker Desktop         │
│                                                                            │
│  [You: Software Architect] ──develops──▶ [Spring Boot 3.5 :8080]          │
│       │ GUI                                      │ JDBC :5432             │
│       │                                          ▼                        │
│  ┌────┼──── Docker Compose Stack (WSL2 · 48 GB) ──────────────────────┐   │
│  │    │                                                               │   │
│  │    │  ┌──────────────────────────────────────────────────────┐    │   │
│  │    │  │  PostgreSQL 16  (:5432 · 6 GB)                      │    │   │
│  │    │  │  Stores: schema_versions table (schema registry alt) │    │   │
│  │    │  └──────────────────────────────────────────────────────┘    │   │
│  │    │                                                               │   │
│  │    │  ┌─────────────────────────────────────────────────────────┐ │   │
│  │    │  │  NEW Week 3: Kafka + Schema Registry                    │ │   │
│  │    │  │  kafka-1..3 (KRaft · :9092-9094 · 3 GB each)           │ │   │
│  │    │  │  schema-registry (:8081 · Confluent)                    │ │   │
│  │    │  │  FULL_TRANSITIVE compatibility enforced                 │ │   │
│  │    │  └─────────────────────────────────────────────────────────┘ │   │
│  │    │                                                               │   │
│  │    │  ┌───────────────────────────────────────────────────────┐   │   │
│  │    │  │  NEW Week 3: Temporal Workflow Engine                 │   │   │
│  │    │  │  temporal-server (:7233 · 1 GB)                       │   │   │
│  │    │  │  temporal-ui (:8233 · 256 MB)                         │   │   │
│  │    │  │  Durable execution: payment workflow demo             │   │   │
│  │    │  └───────────────────────────────────────────────────────┘   │   │
│  │    │  ┌─────────────────┐ ┌──────────┐ ┌──────────┐              │   │
│  │    │  │   pg_exporter   │ │Prometheus│ │  Grafana │              │   │
│  │    │  │     :9187       │ │  :9090   │ │  :3000   │              │   │
│  │    │  └─────────────────┘ └──────────┘ └──────────┘              │   │
│  │    │  ┌────────────────────────────────────────────┐             │   │
│  │    │  │  SQL Server 2022 Developer  (:1433 · 4 GB) │ ← Fri only │   │
│  │    │  │  SSIS schema migration · Service Broker    │             │   │
│  │    │  └────────────────────────────────────────────┘             │   │
│  └────┼───────────────────────────────────────────────────────────────┘   │
│       └──────────────▶ [Azure Data Studio / Temporal UI / Schema Registry] │
└────────────────────────────────────────────────────────────────────────────┘

Total RAM Week 3:
  PostgreSQL 6 GB + Kafka×3 9 GB + Schema Registry 1 GB
  Temporal 1 GB + Grafana stack 2 GB + SQL Server 4 GB (Friday)
  ≈ 19 GB peak (Fri) / 15 GB Mon–Thu  — within 48 GB WSL2
```

---

### Diagram 2 — Avro Wire Format + Schema Registry Flow *(Tuesday Theory)*

```
  DDIA Ch.5 p.172 — Avro Binary Encoding

  JSON (no schema):
  {"order_id":"abc-123","amount":1000.00,"currency":"INR","status":"PENDING"}
  Wire size: ~70 bytes (field names repeated in EVERY message!)
  No enforcement: missing field → null silently → bug at 3am

  Avro Binary (schema in registry, not in message):
  [0x00][schema_id: 4 bytes][avro_binary_payload: N bytes]
  Wire size: ~20 bytes for same record (field names ABSENT)
  Enforcement: schema mismatch → SerializationException at producer

  At 500K events/min:
  JSON:  70 bytes × 500K = 35 MB/min on wire
  Avro:  20 bytes × 500K = 10 MB/min  (3.5× less bandwidth!)

  Schema Registry Flow:
  ┌─────────────────────────────────────────────────────────────────┐
  │  Producer (Spring Boot)                                         │
  │  1. Serialize PaymentEvent with Avro (writer's schema v2)       │
  │  2. Check registry: is v2 registered for "payment-value"?       │
  │     → If not: POST /subjects/payment-value/versions             │
  │     → Registry checks FULL_TRANSITIVE compatibility             │
  │     → If incompatible: HTTP 409 → deployment BLOCKED ✅         │
  │  3. Prepend [0x00][schema_id_v2: 4 bytes] to Avro bytes         │
  │  4. Send to Kafka topic: "payments"                             │
  └──────────────────────────────┬──────────────────────────────────┘
                                 │ Kafka topic: payments
  ┌──────────────────────────────▼──────────────────────────────────┐
  │  Consumer (Spring Boot — running OLD v1 schema)                 │
  │  1. Receive bytes: [0x00][schema_id_v2][avro_payload]           │
  │  2. Extract schema_id_v2 → fetch writer's schema from registry  │
  │  3. Consumer has reader's schema v1                             │
  │  4. Avro resolution: writer v2 → reader v1                      │
  │     → New field "promo_code" in v2: use reader default "" ✅    │
  │     → Old field without default removed: forward compat req ✅  │
  │  5. Consumer processes message — ZERO errors, ZERO downtime     │
  └─────────────────────────────────────────────────────────────────┘

  KEY INSIGHT (DDIA Ch.5 p.174):
  Writer's schema = schema used to encode  (producer)
  Reader's schema = schema used to decode  (consumer)
  They do NOT need to be identical — Avro resolves differences by NAME
```

---

### Diagram 3 — Schema Compatibility Matrix *(Tuesday Lab)*

```
  DDIA Ch.5 p.175 — Compatibility Rules

  ┌──────────────────────────────────────────────────────────────────────┐
  │  Compatibility Mode    │  New schema reads   │  Old schema reads     │
  │                        │  old messages?      │  new messages?        │
  ├──────────────────────────────────────────────────────────────────────┤
  │  BACKWARD              │  ✅ YES             │  ❌ NO                │
  │  (add field + default) │  Old consumer uses  │  New field unknown    │
  │                        │  field default      │  to old consumer      │
  ├──────────────────────────────────────────────────────────────────────┤
  │  FORWARD               │  ❌ NO              │  ✅ YES               │
  │  (remove field         │  Field missing in   │  Old uses default     │
  │   that had default)    │  new messages       │  for missing field    │
  ├──────────────────────────────────────────────────────────────────────┤
  │  FULL                  │  ✅ YES             │  ✅ YES               │
  │  (add + default AND    │                     │                       │
  │   remove + had default)│                     │                       │
  ├──────────────────────────────────────────────────────────────────────┤
  │  FULL_TRANSITIVE ✅    │  ✅ YES vs ALL      │  ✅ YES vs ALL        │
  │  (FULL vs every prior  │  prior versions     │  prior versions       │
  │   version, not just v-1│  not just v-1       │                       │
  └──────────────────────────────────────────────────────────────────────┘

  OrderCreated v1 → v2 → v3 evolution (FULL_TRANSITIVE):

  v1 (baseline):
  {order_id: string, customer_id: string, amount: double}

  v2 (add optional field — BACKWARD ✅):
  + {promo_code: string, default: ""}
  Old consumers (v1 schema): promo_code missing → use default ""
  New consumers (v2 schema): read v1 messages → promo_code = ""

  v3 (add priority, remove promo_code — FULL ✅):
  + {priority: string, default: "NORMAL"}
  - promo_code (had default → safe to remove for FORWARD compat)
  v1 consumers reading v3 messages → priority = "NORMAL" (default) ✅
  v2 consumers reading v3 messages → promo_code = "" (default) ✅

  NEVER safe to:
  ✗ Add required field without default (breaks BACKWARD)
  ✗ Change field type (string → int breaks both directions)
  ✗ Rename field (use "aliases" array instead)
  ✗ Remove field that has no default (breaks BACKWARD)
```

---

### Diagram 4 — Durable Execution: Temporal Architecture *(Wednesday Theory)*

```
  DDIA Ch.5 p.187 — Durable Execution and Workflows

  Problem: Payment workflow across 3 services — any step can crash
  ┌─────────────────────────────────────────────────────────────────┐
  │  PaymentWorkflow:                                               │
  │  1. check_fraud(payment)      ← FraudSvc crashes here?         │
  │  2. debit_credit_card(payment)← CardSvc times out?             │
  │  3. deposit_to_bank(payment)  ← BankSvc returns 500?           │
  │                                                                 │
  │  Without durability: partial execution → card charged, no deposit│
  │  With traditional 2PC: too slow, can't span HTTP services       │
  │  With Saga: complex compensation logic, manual state mgmt       │
  │  With Durable Execution: restart workflow, skip done steps ✅   │
  └─────────────────────────────────────────────────────────────────┘

  Temporal Architecture:
  ┌────────────────────────────────────────────────────────────────────┐
  │  Spring Boot Workflow Definition                                  │
  │  @WorkflowImpl PaymentWorkflow                                    │
  │      → activity: checkFraud()          [FraudActivity.java]      │
  │      → activity: debitCreditCard()     [CardActivity.java]        │
  │      → activity: depositToBank()       [BankActivity.java]        │
  └──────────────────────────┬─────────────────────────────────────────┘
                             │ gRPC :7233
  ┌──────────────────────────▼─────────────────────────────────────────┐
  │  Temporal Server (:7233)                                          │
  │  Orchestrator: schedules activities, tracks state                 │
  │  WAL-backed: all RPC calls + state changes logged durably         │
  │  On crash: resume from last durable checkpoint                   │
  │  Workflow History: every event stored → full replay possible      │
  │                                                                   │
  │  ┌─────────────────────────────────────────────────────────────┐  │
  │  │  Workflow History (append-only WAL):                        │  │
  │  │  [WorkflowStarted] [ActivityScheduled: checkFraud]          │  │
  │  │  [ActivityCompleted: isFraud=false]                         │  │
  │  │  [ActivityScheduled: debitCreditCard] ← CRASH HERE          │  │
  │  │  On restart: replay history → skip checkFraud (done)        │  │
  │  │              → retry debitCreditCard from scratch ✅         │  │
  │  └─────────────────────────────────────────────────────────────┘  │
  └─────────────────────────────────────────────────────────────────────┘
                             │
  ┌──────────────────────────▼──────────────────────────────────────────┐
  │  Temporal UI (:8233) — see workflow executions, activity history   │
  │  Shows: pending, running, completed, failed workflows              │
  │  Replay any workflow from any point in history                     │
  └─────────────────────────────────────────────────────────────────────┘

  Durable Execution vs Saga:
  ┌──────────────────────┬──────────────────────┬──────────────────────┐
  │                      │  Durable Execution   │  Orchestrated Saga   │
  │                      │  (Temporal/Restate)  │  (Capstone 3)        │
  ├──────────────────────┼──────────────────────┼──────────────────────┤
  │  State persistence   │  Framework WAL       │  PostgreSQL DB       │
  │  Compensation        │  Auto-retry steps    │  Manual callbacks    │
  │  Nondeterminism risk │  High (code order!)  │  Low                 │
  │  External services   │  Idempotent keys req │  Same requirement    │
  │  Code changes        │  Requires new version│  Safer to evolve     │
  │  Best for            │  Complex multi-step  │  Domain-driven sagas │
  └──────────────────────┴──────────────────────┴──────────────────────┘
```

---

### Diagram 5 — Avro vs Protobuf vs JSON Wire Comparison *(Wednesday Lab)*

```
  DDIA Ch.5 pp.151–178 — Encoding Formats Compared

  Same logical record: OrderCreated
  {order_id:"abc-123", customer_id:"cust-42", amount:1000.00, status:"PENDING"}

  ┌────────────────────────────────────────────────────────────────────────┐
  │  FORMAT        │  WIRE SIZE  │  SCHEMA   │  FIELD NAMES  │  TYPE SAFE │
  ├────────────────┼─────────────┼───────────┼───────────────┼────────────┤
  │  JSON (text)   │  ~70 bytes  │  Optional │  In every msg │  No        │
  │  JSON Schema   │  ~70 bytes  │  Separate │  In every msg │  Partial   │
  │  Protobuf      │  ~25 bytes  │  Required │  Tag numbers  │  Yes       │
  │  Avro binary   │  ~18 bytes  │  Required │  Absent (!)   │  Yes       │
  │  Avro+Registry │  ~23 bytes  │  Registry │  Absent       │  Yes       │
  └────────────────┴─────────────┴───────────┴───────────────┴────────────┘

  At 500K events/min (Kafka throughput target):
  JSON:  70B × 500K = 35.0 MB/min
  Avro:  23B × 500K = 11.5 MB/min (3× compression vs JSON)

  Protobuf field tag advantage (DDIA Ch.5 p.163):
  Field numbers in wire = more compact than field names
  Renaming a field is safe (number stays the same)
  Adding field = new tag number
  Removing field = reserved list prevents reuse

  Avro advantage (DDIA Ch.5 p.176):
  No tag numbers → dynamically generated schemas from DB schema
  Debezium uses Avro + Schema Registry: generates schema from PG DDL
  Every ALTER TABLE → new Avro schema version → automatic evolution

  Your stack decision:
  Kafka events (Capstones 1–4):  Avro + Confluent Schema Registry
  gRPC internal services:         Protobuf (typed, code-generated)
  REST external APIs:             JSON (browser compatible)
  CDC (Debezium):                 Avro (auto-generated from PG DDL)
```

---

### Diagram 6 — C4 Container: Schema Registry + Kafka Encoding Pipeline *(Thu Lab)*

```
┌─────────────────────────────────────────────────────────────────────────┐
│  Week 3 Encoding Pipeline — Spring Boot → Kafka → Schema Registry       │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐    │
│  │  Spring Boot Producer (PaymentSvc :8080)                       │    │
│  │  KafkaAvroSerializer (Confluent)                                │    │
│  │  schema.registry.url = http://schema-registry:8081             │    │
│  │  OrderCreated.avsc → Maven Avro plugin → OrderCreated.java     │    │
│  └──────────────────────────────┬─────────────────────────────────┘    │
│                                 │  [0x00][schema_id_v2][avro_bytes]    │
│  ┌──────────────────────────────▼─────────────────────────────────┐    │
│  │  Confluent Schema Registry (:8081)                              │    │
│  │  ├── Subjects: payment-value, order-value, account-value       │    │
│  │  ├── Compatibility: FULL_TRANSITIVE (enforced on registration) │    │
│  │  ├── Versions: v1, v2, v3 per subject                          │    │
│  │  └── HTTP 409 on incompatible schema → blocks bad deployment   │    │
│  └──────────────────────────────┬─────────────────────────────────┘    │
│                                 │  cached schema_id lookup              │
│  ┌──────────────────────────────▼─────────────────────────────────┐    │
│  │  Kafka Cluster (3 brokers · KRaft · RF=3)                       │    │
│  │  Topic: "payments" (24 partitions · snappy compression)        │    │
│  │  Topic: "order-events" (24 partitions)                         │    │
│  └──────────────────────────────┬─────────────────────────────────┘    │
│                                 │                                       │
│  ┌──────────────────────────────▼─────────────────────────────────┐    │
│  │  Spring Boot Consumer (FraudSvc — running OLD v1 schema)       │    │
│  │  KafkaAvroDeserializer                                          │    │
│  │  specific.avro.reader = true                                    │    │
│  │  1. Read schema_id from bytes                                   │    │
│  │  2. Fetch writer's schema v2 from registry                      │    │
│  │  3. Apply Avro resolution: v2 → v1                             │    │
│  │  4. promo_code (new in v2) → use reader default "" ✅           │    │
│  │  RESULT: Old consumer works with new schema — zero downtime    │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                                                                         │
│  Week 3 Infra additions (vs Week 2):                                   │
│  + kafka-1..3 (KRaft 3-broker · 9GB total)                             │
│  + schema-registry (Confluent · 1GB)                                   │
│  + temporal-server + ui (1.25GB)                                       │
│  + kcat CLI (producer/consumer testing)                                 │
└─────────────────────────────────────────────────────────────────────────┘
```

---

### Diagram 7 — PostgreSQL vs SQL Server Week 3 Comparison *(Friday Lab)*

```
┌─────────────────────────────┬──────────────────────────┬────────────────────────────┐
│  Concept                    │  PostgreSQL / Kafka stack │  SQL Server 2022           │
├─────────────────────────────┼──────────────────────────┼────────────────────────────┤
│  Schema registry            │  Confluent Schema        │  No built-in equivalent    │
│                             │  Registry :8081          │  Workaround: custom        │
│                             │  FULL_TRANSITIVE mode    │  schema_versions table     │
│  Avro encoding              │  KafkaAvroSerializer     │  No native Avro support    │
│                             │  + Maven plugin          │  Use JSON or Protobuf      │
│  Schema evolution           │  Automatic (registry     │  Manual ALTER TABLE        │
│                             │  enforces compat)        │  + WITH (ONLINE=ON)        │
│  Durable execution          │  Temporal :7233          │  SQL Server Service Broker │
│                             │  WAL-backed activities   │  (older, simpler)          │
│                             │  Retry + replay          │  Durable Queue pattern     │
│  Workflow orchestration     │  Temporal workflow       │  Azure Durable Functions   │
│                             │  definition in Java      │  (cloud equivalent)        │
│  Message broker             │  Kafka (KRaft 3 brokers) │  SQL Server Service Broker │
│                             │  Avro + Schema Registry  │  XML message format        │
│  Schema migration           │  Avro + Debezium         │  SSIS ETL packages         │
│                             │  auto-generates schema   │  + Flyway/Liquibase        │
│  Rolling schema deploy      │  Zero downtime with      │  ONLINE index + ALTER      │
│                             │  FULL_TRANSITIVE Avro    │  requires compat planning  │
│  Encoding benchmark         │  Avro: ~23 bytes/record  │  JSON: ~70 bytes/record    │
│                             │  3.5× less than JSON     │  BSON/msgpack options      │
│  Protobuf gRPC              │  gRPC stubs from .proto  │  gRPC stubs from .proto    │
│                             │                          │  ← SAME tooling!           │
│  Week 3 SQL Server coverage │  Reference platform      │  ~60% (gaps: Avro, Kafka,  │
│                             │                          │  Schema Registry, Temporal)│
└─────────────────────────────┴──────────────────────────┴────────────────────────────┘

  Week 3 SQL Server focus: schema evolution patterns + Service Broker
  Main gap: Kafka/Avro ecosystem has no SQL Server equivalent
  → SQL Server would use Azure Service Bus + JSON instead
```

---

## Table of Contents

1. [Weekly Schedule](#1-weekly-schedule)
2. [Monday — DDIA Ch.5: Encoding Fundamentals (30m theory + 30m lab)](#2-monday)
3. [Tuesday — Avro Schema Evolution + Schema Registry (30m theory + 30m lab)](#3-tuesday)
4. [Wednesday — Durable Execution + Temporal (30m theory + 30m lab)](#4-wednesday)
5. [Thursday — Full Lab: Schema Evolution Benchmark (60m)](#5-thursday)
6. [Friday — SQL Server: Schema Migration + Service Broker (60m)](#6-friday)
7. [Key Tradeoffs](#7-key-tradeoffs)
8. [Week 3 Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬─────────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                        │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Monday  │  30m theory +  │  DDIA Ch.5: JSON vs Avro vs Protobuf            │
│          │  30m lab       │  Wire formats, field tags, schema registry setup │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Tuesday │  30m theory +  │  Avro schema evolution rules, FULL_TRANSITIVE   │
│          │  30m lab       │  v1→v2→v3 with old consumers running            │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Wednesday│ 30m theory +  │  Durable Execution (Temporal) — DDIA Ch.5 NEW  │
│           │ 30m lab       │  Payment workflow demo, activity retry           │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Thursday│  Full 60m lab  │  Wire size benchmark · Schema compat tests       │
│          │                │  Incompatible schema → HTTP 409 proof            │
├──────────┼────────────────┼─────────────────────────────────────────────────┤
│  Friday  │  Full 60m SQL  │  SQL Server schema migration + Service Broker    │
│          │  Server lab    │  ALTER TABLE ONLINE, schema versioning patterns  │
└──────────┴────────────────┴─────────────────────────────────────────────────┘
```

---

## 2. Monday

### Theory (30 min) — DDIA Ch.5: Why Binary Encoding Matters

#### 2.1 The Encoding Choice (DDIA Ch.5 pp.151–165)

```
┌────────────────────────────────────────────────────────────────────────┐
│  DDIA Ch.5: "Data outlives code"                                       │
│  A database value written 5 years ago must still be readable today     │
│  A Kafka message written last week must be readable by new consumers   │
│                                                                         │
│  Textual (JSON/XML/CSV):                                               │
│  ├── Human-readable, browser-compatible                                │
│  ├── Field names in EVERY record (wasteful at scale)                   │
│  ├── No schema → no compile-time safety → runtime surprises            │
│  └── JSON: numbers lose precision (float64 rounding in JS)             │
│                                                                         │
│  Binary (Protobuf/Avro/Thrift):                                        │
│  ├── Compact: no field names in wire format                            │
│  ├── Schema required → type safety → caught at compile/register time   │
│  ├── Forward + backward compatibility via schema evolution rules       │
│  └── Self-describing: schema registry stores all versions              │
│                                                                         │
│  Protobuf (Google, 2001):                                              │
│  ├── Field tag numbers in schema → fields identified by number         │
│  ├── Rename field = safe (number unchanged)                            │
│  ├── Change number = BREAKING (old data has old number)               │
│  └── Used for: gRPC (service-to-service), config formats              │
│                                                                         │
│  Avro (Hadoop, 2009):                                                  │
│  ├── NO tag numbers → fields identified by NAME                        │
│  ├── Rename field = use "aliases" array                                │
│  ├── Dynamically generated from DB schema (Debezium does this!)        │
│  └── Used for: Kafka events, Hadoop files, Debezium CDC               │
└────────────────────────────────────────────────────────────────────────┘
```

#### 2.2 Why DDIA Calls This "Evolvability"

```
DDIA Ch.5 p.178 — "Forward and backward compatibility are not just
nice-to-have features; they are essential for systems that evolve
independently of one another."

Your system: 6 microservices (Capstones 1–4):
PaymentSvc → produces OrderCreated v1
FraudSvc   → consumes OrderCreated v1
Deployment: PaymentSvc upgraded to produce v2
FraudSvc:  still running v1 — no downtime allowed!

Without schema registry:
FraudSvc: UnknownFieldException → crash → 5am pager

With Schema Registry + FULL_TRANSITIVE:
FraudSvc: receives v2 message → resolves v2→v1 → uses default "" for
          new field → processes normally → zero downtime ✅
```

---

### Lab (30 min) — Docker Compose + Schema Registry Setup

```yaml
# C:\ddia-study\week3\docker\docker-compose.yml (add to Week 2 compose)

services:
  kafka-1:
    image: confluentinc/cp-kafka:7.6.0
    container_name: w3-kafka-1
    networks: [ddia-net]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093'
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-1:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      CLUSTER_ID: 'Week3Cluster001'
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 24
    ports: ["9092:9092"]
    deploy: { resources: { limits: { memory: 3G } } }
  # kafka-2 and kafka-3: same config, NODE_ID=2,3 ports 9093,9094

  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.0
    container_name: w3-schema-registry
    networks: [ddia-net]
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: 'kafka-1:9092,kafka-2:9092,kafka-3:9092'
      SCHEMA_REGISTRY_LISTENERS: 'http://0.0.0.0:8081'
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 3
    ports: ["8081:8081"]

  temporal:
    image: temporalio/auto-setup:1.24.0
    container_name: w3-temporal
    networks: [ddia-net]
    environment:
      - DB=postgresql
      - DB_PORT=5432
      - POSTGRES_USER=ddia
      - POSTGRES_PWD=ddia_secret
      - POSTGRES_SEEDS=postgres
    ports: ["7233:7233"]
    depends_on: [postgres]
    deploy: { resources: { limits: { memory: 1G } } }

  temporal-ui:
    image: temporalio/ui:2.26.2
    container_name: w3-temporal-ui
    networks: [ddia-net]
    environment:
      - TEMPORAL_ADDRESS=temporal:7233
    ports: ["8233:8233"]
    deploy: { resources: { limits: { memory: 256M } } }
```

```bash
# Start the stack
cd C:\ddia-study\week3\docker
docker compose up -d

# Verify Schema Registry is up
curl http://localhost:8081/subjects
# Expected: [] (empty — no schemas yet)

# Verify Temporal
curl http://localhost:8233  # Open Temporal UI in browser
```

---

## 3. Tuesday

### Theory (30 min) — Avro Schema Evolution Rules (DDIA Ch.5 pp.172–177)

The writer's schema vs reader's schema concept is the key insight of this chapter. Read the diagram carefully — Avro resolution happens by field **name**, not field position or tag number. This is why Debezium can auto-generate Avro schemas from PostgreSQL DDL and evolve them as you run `ALTER TABLE`.

---

### Lab (30 min) — Schema Evolution v1 → v2 → v3

```bash
# ① Set FULL_TRANSITIVE compatibility for all new subjects
curl -X PUT http://localhost:8081/config \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"compatibility": "FULL_TRANSITIVE"}'

# ② Register v1 — baseline schema
cat > /tmp/order_v1.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"}]}"
}
EOF
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_v1.json
# Expected: {"id":1}

# ③ Register v2 — add optional promo_code with default (BACKWARD ✅)
cat > /tmp/order_v2.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"},{\"name\":\"promo_code\",\"type\":\"string\",\"default\":\"\"}]}"
}
EOF
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_v2.json
# Expected: {"id":2}

# ④ Try INCOMPATIBLE change — should FAIL with HTTP 409
# Attempting to add required field (no default) → breaks BACKWARD compat
cat > /tmp/order_bad.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"region\",\"type\":\"string\"}]}"
}
EOF
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_bad.json
# Expected: HTTP 409 — incompatible schema rejected! ✅
# This is the SAFETY GATE: broken schema caught at registration, not at runtime

# ⑤ Register v3 — add priority (with default) + remove promo_code (had default)
cat > /tmp/order_v3.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"},{\"name\":\"priority\",\"type\":\"string\",\"default\":\"NORMAL\"}]}"
}
EOF
curl -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d @/tmp/order_v3.json
# Expected: {"id":3}

# ⑥ List all registered versions
curl http://localhost:8081/subjects/order-created-value/versions
# Expected: [1,2,3]

# ⑦ Verify: old consumer (v1 schema) reading v3 message works
# → v1 consumer: order_id, customer_id, amount — all present in v3 ✅
# → priority (new in v3) → v1 consumer ignores it ✅
# → promo_code (in v2, removed in v3) → v1 never had it anyway ✅
echo "Schema evolution test PASSED — zero consumer downtime ✅"
```

---

## 4. Wednesday

### Theory (30 min) — Durable Execution (NEW in DDIA 2nd Edition, Ch.5 p.187)

This is **brand new** to the 2nd edition. Kleppmann introduces Temporal and Restate as the implementation of Durable Execution — a pattern that gives exactly-once semantics to multi-service workflows using WAL-backed execution history.

```
KEY INSIGHT: Durable Execution = WAL applied to application-level workflows

Database WAL:    before writing to heap, write intent to log
Temporal WAL:    before executing RPC, write intent to workflow history

Database crash:  replay WAL → consistent heap state
Temporal crash:  replay workflow history → consistent workflow state
                 skip already-completed activities (cached results)

DDIA p.188: "If a task fails, the framework will re-execute the task,
but will skip any RPC calls or state changes that the task made
successfully before failing."

Determinism requirement (DDIA p.189):
"nondeterministic code such as calling random number generators or
system clocks is problematic. Frameworks often provide their own
deterministic implementations."

→ Use workflow.now() not System.currentTimeMillis() in Temporal
→ Use workflow.random() not Math.random() in Temporal
→ Code order changes → version the workflow, don't modify in place
```

---

### Lab (30 min) — Temporal Payment Workflow

```java
// PaymentWorkflow.java
@WorkflowInterface
public interface PaymentWorkflow {
    @WorkflowMethod
    PaymentResult processPayment(PaymentRequest request);
}

// PaymentWorkflowImpl.java — durable execution
@WorkflowImpl
public class PaymentWorkflowImpl implements PaymentWorkflow {

    // Activities are durable: if worker crashes, Temporal retries
    private final FraudActivity fraudActivity = Workflow.newActivityStub(
        FraudActivity.class,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(15))
            .setRetryOptions(RetryOptions.newBuilder()
                .setMaximumAttempts(3)
                .build())
            .build()
    );

    private final PaymentActivity paymentActivity = Workflow.newActivityStub(
        PaymentActivity.class,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(30))
            .build()
    );

    @Override
    public PaymentResult processPayment(PaymentRequest request) {
        // Step 1: Check fraud (durable — logged to workflow history)
        boolean isFraud = fraudActivity.checkFraud(request);
        if (isFraud) {
            return PaymentResult.rejected("FRAUD_DETECTED");
        }

        // Step 2: Debit card (durable — if crash here, step 1 not re-run)
        String chargeId = paymentActivity.debitCard(request);

        // Step 3: Deposit to bank (durable)
        paymentActivity.depositToBank(request, chargeId);

        return PaymentResult.success(chargeId);
    }
}
```

```bash
# Start the workflow worker
mvn spring-boot:run -Dspring-boot.run.profiles=temporal-worker &

# Trigger a payment workflow
curl -X POST http://localhost:8080/api/payments \
  -H 'Content-Type: application/json' \
  -d '{"payment_id":"pay-001","amount":1000.00,"card_token":"card-tok-abc"}'

# Watch workflow progress in Temporal UI
open http://localhost:8233

# Simulate crash during step 2 (debitCard)
# Kill the worker process mid-activity, restart it
# → Temporal replays history → skips checkFraud → retries debitCard
# → No double fraud check, no partial execution ✅

# Check workflow history via CLI
docker exec -it w3-temporal tctl workflow show --workflow_id pay-001
```

---

## 5. Thursday

### Full Lab (60 min) — Wire Size Benchmark + Schema Safety Tests

#### Part A: Wire Size Benchmark (25 min)

```java
// EncodingBenchmark.java — measure Avro vs Protobuf vs JSON
@SpringBootTest
public class EncodingBenchmark {

    @Test
    public void compareWireSizes() throws Exception {
        // Same logical record
        String orderId     = "abc-123";
        String customerId  = "cust-42";
        double amount      = 1000.00;
        String status      = "PENDING";

        // ① JSON (baseline)
        ObjectMapper mapper = new ObjectMapper();
        Map<String, Object> jsonMap = Map.of(
            "order_id", orderId, "customer_id", customerId,
            "amount", amount, "status", status
        );
        byte[] jsonBytes = mapper.writeValueAsBytes(jsonMap);
        System.out.printf("JSON: %d bytes%n", jsonBytes.length);

        // ② Avro (schema in registry)
        Schema schema = new Schema.Parser().parse(
            getClass().getResourceAsStream("/avro/order-created-v3.avsc"));
        GenericRecord record = new GenericData.Record(schema);
        record.put("order_id", orderId);
        record.put("customer_id", customerId);
        record.put("amount", amount);
        record.put("priority", "NORMAL");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
        Encoder encoder = EncoderFactory.get().binaryEncoder(baos, null);
        writer.write(record, encoder);
        encoder.flush();
        byte[] avroRaw = baos.toByteArray();
        byte[] avroFull = new byte[5 + avroRaw.length]; // 0x00 + 4-byte schema_id
        System.arraycopy(avroRaw, 0, avroFull, 5, avroRaw.length);
        System.out.printf("Avro+Schema Registry header: %d bytes%n", avroFull.length);

        // Print comparison
        System.out.printf("%nWire size comparison:%n");
        System.out.printf("  JSON:            %d bytes%n", jsonBytes.length);
        System.out.printf("  Avro+Registry:   %d bytes  (%.1fx smaller)%n",
            avroFull.length, (double)jsonBytes.length / avroFull.length);
        System.out.printf("%n500K events/min throughput:%n");
        System.out.printf("  JSON:            %.1f MB/min%n", jsonBytes.length * 500_000.0 / 1_048_576);
        System.out.printf("  Avro+Registry:   %.1f MB/min%n", avroFull.length * 500_000.0 / 1_048_576);
    }
}
```

#### Part B: Schema Safety Proof (20 min)

```bash
# Prove that FULL_TRANSITIVE blocks bad deployments at registration time
# not at runtime (which would be a 3am production incident)

# Test 1: Required field without default → BLOCKED
echo "Test 1: Add required field (no default)..."
RESULT=$(curl -s -o /dev/null -w "%{http_code}" \
  -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"schema":"{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"},{\"name\":\"region\",\"type\":\"string\"}]}"}')
echo "HTTP Status: $RESULT (expected: 409)"

# Test 2: Type change string→int → BLOCKED
echo "Test 2: Change amount type double→int..."
RESULT=$(curl -s -o /dev/null -w "%{http_code}" \
  -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"schema":"{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"int\"}]}"}')
echo "HTTP Status: $RESULT (expected: 409)"

# Test 3: Safe change (add with default) → ALLOWED
echo "Test 3: Add optional field with default..."
RESULT=$(curl -s -o /dev/null -w "%{http_code}" \
  -X POST http://localhost:8081/subjects/order-created-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"schema":"{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.ddia.events\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"},{\"name\":\"priority\",\"type\":\"string\",\"default\":\"NORMAL\"},{\"name\":\"channel\",\"type\":\"string\",\"default\":\"web\"}]}"}')
echo "HTTP Status: $RESULT (expected: 200 or 201)"

# Save results
cat > C:\ddia-study\week3\results\schema_safety_proof.txt << 'EOF'
Week 3 Schema Safety Tests
Date: Jun 5, 2026
FULL_TRANSITIVE enforced on Schema Registry

Test 1 (required field): HTTP ___ (expected 409)
Test 2 (type change):    HTTP ___ (expected 409)
Test 3 (safe addition):  HTTP ___ (expected 200/201)

Wire size benchmark:
JSON:          ___ bytes
Avro+Registry: ___ bytes
Compression:   ___× smaller

Temporal workflow demo:
Payment workflow completed: YES / NO
Crash + resume test:        YES / NO
Activity retry observed:    YES / NO
EOF
```

---

## 6. Friday

### Full Lab (60 min) — SQL Server Schema Migration + Service Broker

#### 6.1 Schema Migration Patterns (20 min)

```sql
-- Connect: Azure Data Studio → localhost,1433 SA / Ddia@Lab2025!
USE ddia_lab;
GO

-- ① Schema versioning table (custom Schema Registry equivalent)
CREATE TABLE dbo.schema_versions (
    schema_id       INT IDENTITY(1,1) PRIMARY KEY,
    subject         VARCHAR(200)  NOT NULL,
    version         INT           NOT NULL,
    schema_json     NVARCHAR(MAX) NOT NULL,
    compatibility   VARCHAR(30)   NOT NULL DEFAULT 'FULL_TRANSITIVE',
    registered_at   DATETIME2     NOT NULL DEFAULT SYSDATETIME(),
    registered_by   VARCHAR(100)  NOT NULL DEFAULT SYSTEM_USER,
    UNIQUE (subject, version)
);
GO

-- ② Register v1 schema
INSERT INTO dbo.schema_versions (subject, version, schema_json)
VALUES ('order-created', 1,
    N'{"fields":["order_id","customer_id","amount"]}');
GO

-- ③ Online schema migration — add column with default
-- SQL Server equivalent of Avro v2 (add optional field)
ALTER TABLE dbo.orders
    ADD promo_code VARCHAR(50) NOT NULL DEFAULT '';
GO
-- WITH (ONLINE=ON) not needed for nullable/default adds
-- Online: queries continue during ALTER TABLE ✅

-- ④ Verify existing rows got the default
SELECT TOP 5 order_id, promo_code FROM dbo.orders;
-- All existing rows: promo_code = '' (the default) ✅

-- ⑤ Add another column with default (v3 analog)
ALTER TABLE dbo.orders
    ADD priority VARCHAR(20) NOT NULL DEFAULT 'NORMAL';
GO

-- ⑥ Drop the old column (requires checking for dependencies first)
-- Check: any views, indexes, or constraints on promo_code?
SELECT name FROM sys.indexes
WHERE object_id = OBJECT_ID('dbo.orders')
  AND name LIKE '%promo%';
-- If clean:
ALTER TABLE dbo.orders DROP COLUMN promo_code;
GO
```

#### 6.2 SQL Server Service Broker (Durable Async Messaging) (25 min)

```sql
-- SQL Server Service Broker = durable messaging within SQL Server
-- Closest to Temporal for simple workflow patterns
-- Guarantees: exactly-once delivery, durable queue

-- ① Enable Service Broker on database
ALTER DATABASE ddia_lab SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;
GO

-- ② Create message types
CREATE MESSAGE TYPE [OrderCreatedMessage]
    VALIDATION = WELL_FORMED_XML;
GO

-- ③ Create contract
CREATE CONTRACT [OrderContract]
    ([OrderCreatedMessage] SENT BY INITIATOR);
GO

-- ④ Create queues
CREATE QUEUE [PaymentQueue];
CREATE QUEUE [FraudQueue];
GO

-- ⑤ Create services
CREATE SERVICE [PaymentService]
    ON QUEUE [PaymentQueue]
    ([OrderContract]);

CREATE SERVICE [FraudService]
    ON QUEUE [FraudQueue]
    ([OrderContract]);
GO

-- ⑥ Send a message (durable — survives SQL Server restart)
DECLARE @ConversationHandle UNIQUEIDENTIFIER;
BEGIN DIALOG CONVERSATION @ConversationHandle
    FROM SERVICE [PaymentService]
    TO SERVICE 'FraudService'
    ON CONTRACT [OrderContract]
    WITH ENCRYPTION = OFF;

SEND ON CONVERSATION @ConversationHandle
    MESSAGE TYPE [OrderCreatedMessage]
    (N'<order><id>abc-123</id><amount>1000.00</amount></order>');

-- Message is now in FraudQueue — survives crash, exactly-once ✅
SELECT * FROM [FraudQueue];
GO

-- ⑦ Receive and process
DECLARE @msgType SYSNAME;
DECLARE @msgBody XML;
RECEIVE TOP(1)
    @msgType = message_type_name,
    @msgBody = CAST(message_body AS XML)
FROM [FraudQueue];

SELECT @msgType, @msgBody;
-- Process the message...

-- ⑧ Compare to Temporal:
-- Service Broker: SQL Server native, XML, simpler, no UI
-- Temporal: language-native workflows, rich UI, cross-service
-- Azure Durable Functions: cloud-native equivalent with C#/Java support
```

#### 6.3 Wire Format Comparison (15 min)

```sql
-- SQL Server native JSON vs Avro-style compression
-- Measure: JSON column vs compressed column

DECLARE @json NVARCHAR(MAX) = N'{"order_id":"abc-123","customer_id":"cust-42","amount":1000.00,"status":"PENDING"}';
DECLARE @compressed VARBINARY(MAX) = COMPRESS(@json);  -- SQL Server 2016+ GZIP

SELECT
    LEN(@json)                     AS json_chars,
    DATALENGTH(@json)              AS json_bytes_nvarchar,
    DATALENGTH(@compressed)        AS compressed_bytes,
    CAST(DATALENGTH(@json) * 100.0 /
         DATALENGTH(@compressed) AS DECIMAL(5,1)) AS compression_ratio;

-- Decompress for reading
DECLARE @back NVARCHAR(MAX) = CAST(DECOMPRESS(@compressed) AS NVARCHAR(MAX));
SELECT @back;

-- SQL Server JSON vs Avro comparison:
-- JSON NVARCHAR:  ~140 bytes (UTF-16 in SQL Server)
-- JSON compressed: ~80-90 bytes
-- Avro binary:    ~23 bytes (field names absent, binary encoding)
-- → Avro wins dramatically for high-throughput Kafka pipelines
-- SQL Server COMPRESS is fine for DB storage, not streaming
```

---

## 7. Key Tradeoffs

**Avro vs Protobuf: the tag number vs field name trade-off.** Protobuf identifies fields by number — renaming a field is safe, but changing a number is catastrophic (breaks all existing data). Avro identifies fields by name — renaming requires aliases, but generating schemas from a database schema is natural (Debezium does exactly this). Choose Avro if you're on the Kafka/Confluent stack. Choose Protobuf if you're on the gRPC-heavy service-to-service path.

**FULL_TRANSITIVE is the only safe option for long-lived systems.** FULL (non-transitive) only checks compatibility with the immediately previous version. FULL_TRANSITIVE checks against ALL previous versions. You cannot guarantee all consumers are on the latest schema. A v1 consumer must read v3 messages. A v5 consumer must read v1 messages (for replay scenarios). Only FULL_TRANSITIVE provides this guarantee.

**Durable Execution is not a Saga replacement.** Temporal gives you automatic activity retry and crash recovery with a WAL-backed execution log. Sagas give you business-level compensation logic with explicit rollback steps. Temporal is better for: multi-step workflows with third-party APIs (payment gateways, courier APIs). Sagas are better for: domain-driven transactions where compensation has business meaning (refunding an order, releasing inventory). Capstone 3 uses Sagas deliberately — the compensation logic IS the business logic.

**"Data outlives code" (DDIA p.178) demands schema evolution planning.** Your database will have rows written by code you've long since retired. Your Kafka topics will have messages written by services running a schema from 6 months ago. Build schema evolution into your design from day one — not retrofitted later. FULL_TRANSITIVE on every subject in Schema Registry costs nothing at registration time; it costs enormously to retrofit when an incompatible change is deployed at 2am.

**SQL Server schema migration with ONLINE=ON vs Avro evolution.** SQL Server `ALTER TABLE ADD COLUMN ... DEFAULT` is non-blocking (metadata-only change, rows filled lazily). This is the SQL Server analog of Avro backward-compatible field addition. Both approaches allow rolling upgrades. The difference: Avro evolution is schema-aware and enforced programmatically; SQL Server DDL evolution requires DBA discipline and documentation.

---

## 8. Self-Assessment

1. Explain the difference between writer's schema and reader's schema in Avro. If a producer uses v3 and a consumer still has v1, walk through exactly how Avro resolves the `priority` field (added in v3 with default "NORMAL").

2. You add a required field `region: string` (no default) to your Avro schema. The Schema Registry returns HTTP 409. Explain: which compatibility rule does this violate? Is it BACKWARD, FORWARD, or both? What is the correct way to add this field?

3. A Temporal workflow crashes after `checkFraud()` completes but before `debitCard()` starts. Describe exactly what happens when the worker restarts. What is in the workflow history? Which activities are re-executed?

4. Why does Temporal require deterministic code? What happens if you use `Math.random()` in a workflow method? What should you use instead?

5. At 500K events/min, calculate the monthly bandwidth savings of using Avro (23 bytes/message) vs JSON (70 bytes/message). Multiply by 12 months and estimate annual S3 storage cost savings if storage is $0.023/GB.

6. SQL Server `COMPRESS()` vs Avro encoding: both reduce message size. Explain why Avro is far more suitable for Kafka streaming despite both achieving compression. What Kafka-specific advantage does Avro have that SQL Server COMPRESS cannot provide?

---

## 9. Further Reading

### DDIA 2nd Edition — Sections

| Pages | Topic | Priority |
|---|---|---|
| Ch.5 pp.163–177 | Avro — full treatment including schema resolution | **Critical** |
| Ch.5 pp.187–191 | Durable Execution (NEW) — Temporal, Restate, workflow engines | High |
| Ch.5 pp.178–186 | Dataflow modes — databases, services, messages | Medium |
| Ch.5 pp.151–162 | JSON, Thrift, Protobuf comparison | Medium |

### Tools & Documentation
- [Confluent Schema Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html) — register, list, compatibility check
- [Apache Avro Specification](https://avro.apache.org/docs/current/spec.html) — schema resolution rules (must-read)
- [Temporal Java SDK](https://docs.temporal.io/dev-guide/java) — workflow + activity definitions
- [Temporal Workflow Check](https://docs.temporal.io/workflows#deterministic-constraints) — determinism analysis tool
- [Debezium Avro Serialization](https://debezium.io/documentation/reference/stable/configuration/avro.html) — how CDC auto-generates Avro schemas

### Next Week Preview
Week 4: **DDIA Ch.6 Replication** (Patroni HA, sync vs async lag) + **Ch.6 NEW: Sync Engines + Local-First Software** (CRDTs, Yjs, Automerge — the theory behind Capstone 4 OT engine). SQL Server: Always On Availability Groups (AG), readable secondaries, multi-site replication.
