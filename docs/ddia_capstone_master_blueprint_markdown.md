# DDIA Capstone Master Blueprint

# Purpose

This document is a complete blueprint for mastering:

- Designing Data-Intensive Applications (DDIA)
- Distributed systems
- Database internals
- Event-driven architecture
- Kafka internals
- PostgreSQL internals
- CDC pipelines
- Scalability engineering
- Reliability engineering
- CAP theorem
- PACELC theorem
- ACID transactions
- CQRS
- Saga pattern
- Event sourcing
- Fault tolerance
- Distributed consistency
- High availability systems

This is not just a coding project.

This is a:
- systems design exercise
- distributed systems lab
- backend architecture platform
- production-grade engineering simulation

---

# Overall Learning Architecture

The learning roadmap is divided into 3 progressive capstone projects.

| Project | Focus Area | Major Concepts |
|---|---|---|
| Project 1 | Database Systems | WAL, MVCC, Replication, Transactions |
| Project 2 | Streaming Systems | Kafka, Streams, CQRS, Eventual Consistency |
| Project 3 | Distributed Commerce Platform | CDC, Saga, Outbox, Fault Tolerance |

---

# SYSTEM-WIDE ENGINEERING GOALS

The entire platform should demonstrate:

## Reliability

The system should:
- recover from crashes
- survive broker failures
- survive DB restarts
- avoid data loss
- support retries
- tolerate transient failures

---

## Scalability

The system should support:
- horizontal scaling
- partitioning
- replication
- stateless services
- distributed processing
- asynchronous messaging

---

## Maintainability

The system should:
- use modular microservices
- separate read/write concerns
- support schema evolution
- support observability
- support independent deployments

---

# TARGET TOPOLOGY

# Infrastructure Topology

```text
                        ┌──────────────────┐
                        │  API Gateway     │
                        └────────┬─────────┘
                                 │
             ┌───────────────────┼────────────────────┐
             │                   │                    │
             ▼                   ▼                    ▼
      ┌────────────┐      ┌────────────┐      ┌────────────┐
      │ Order Svc  │      │ PaymentSvc │      │InventorySvc│
      └─────┬──────┘      └─────┬──────┘      └─────┬──────┘
            │                   │                   │
            ▼                   ▼                   ▼
      ┌─────────────────────────────────────────────────┐
      │               Kafka Cluster                     │
      └─────────────────────────────────────────────────┘
            │                   │                   │
            ▼                   ▼                   ▼
      ┌───────────┐      ┌────────────┐      ┌───────────┐
      │Analytics  │      │Notification│      │ShippingSvc│
      └───────────┘      └────────────┘      └───────────┘

                         ▼
                ┌────────────────┐
                │ PostgreSQL     │
                │ Primary Node   │
                └────────────────┘
                         │
                         ▼
                ┌────────────────┐
                │ PostgreSQL     │
                │ Replica Node   │
                └────────────────┘
```

---

# TARGET NON-FUNCTIONAL REQUIREMENTS

| Metric | Target |
|---|---|
| TPS (Transactions Per Second) | 500–2000 |
| QPS (Queries Per Second) | 5000+ |
| Kafka Throughput | 50K events/minute |
| Availability Goal | 99.9% |
| Max API Latency | <200ms |
| Event Processing Delay | <5 seconds |
| Replica Lag | <3 seconds |
| Consumer Recovery | <30 seconds |

---

# CAP THEOREM ANALYSIS

# What is CAP?

In distributed systems, only 2 of the following 3 can be fully guaranteed simultaneously:

- Consistency
- Availability
- Partition Tolerance

Partition tolerance is mandatory in modern distributed systems.

Therefore systems usually trade between:
- consistency
- availability

---

# CAP Decisions in This Platform

| Component | CAP Preference |
|---|---|
| PostgreSQL Primary DB | CP |
| Kafka | AP-ish with durability tradeoffs |
| Redis Cache | AP |
| CQRS Read Models | AP |
| Payment Transactions | CP |
| Notification System | AP |

---

# PACELC ANALYSIS

# What is PACELC?

If Partition occurs:
- choose Availability or Consistency

Else:
- choose Latency or Consistency

---

# PACELC Decisions

| System | PACELC Choice |
|---|---|
| Kafka | PA/EL |
| PostgreSQL | PC/EC |
| Redis | PA/EL |
| CQRS Read Model | PA/EL |

---

# ACID ANALYSIS

# ACID Properties

## Atomicity

Transactions either:
- fully succeed
- fully fail

Implementation:
- PostgreSQL transactions
- Spring @Transactional

---

## Consistency

The database always moves between valid states.

Implementation:
- constraints
- foreign keys
- transactional integrity

---

## Isolation

Concurrent transactions do not corrupt data.

Implementation:
- MVCC
- SERIALIZABLE isolation
- optimistic locking

---

## Durability

Committed data survives crashes.

Implementation:
- WAL
- replication
- fsync

---

# PROJECT 1 — DISTRIBUTED DATABASE ENGINEERING PLATFORM

# Goals

Understand:
- WAL
- MVCC
- transactions
- replication
- partitioning
- indexing
- concurrency

---

# Architecture

```text
Clients
   │
   ▼
Order API
   │
   ▼
PostgreSQL Primary
   │
   ▼
PostgreSQL Replica
```

---

# Database Schema

# orders

```sql
CREATE TABLE orders (
    order_id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    amount NUMERIC(12,2),
    status VARCHAR(50),
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);
```

---

# Indexing Strategy

| Column | Index Type | Reason |
|---|---|---|
| order_id | Primary Key | Fast lookup |
| customer_id | B-Tree | Query optimization |
| created_at | B-Tree | Time range filtering |
| status | Partial Index | Frequent filtering |

---

# Partitioning Strategy

# Range Partitioning

```sql
PARTITION BY RANGE(created_at)
```

Partitions:
- monthly partitions
- automatic archival
- partition pruning

---

# WAL Concepts

# Write Flow

```text
Client Request
    ↓
Shared Buffer
    ↓
WAL Entry
    ↓
fsync()
    ↓
Commit ACK
```

---

# Replication Flow

```text
Primary WAL
    ↓
Streaming Replication
    ↓
Replica WAL Replay
    ↓
Replica Query Availability
```

---

# Failure Simulations

## Simulate:

- replica lag
- DB restart
- network delay
- deadlocks
- transaction rollback

---

# Reliability Features

| Feature | Purpose |
|---|---|
| WAL | Crash recovery |
| Replication | High availability |
| Retry logic | Fault tolerance |
| Transactions | Data consistency |
| MVCC | Concurrent safety |

---

# PROJECT 2 — EVENT STREAMING PLATFORM

# Goals

Understand:
- Kafka internals
- partitioning
- replication
- consumer groups
- stream processing
- CQRS
- eventual consistency

---

# Kafka Topology

```text
Producer Services
        │
        ▼
┌────────────────────┐
│ Kafka Cluster      │
│ 3 Brokers          │
│ RF=3               │
└────────────────────┘
        │
        ▼
Consumer Services
```

---

# Kafka Cluster Configuration

| Setting | Value |
|---|---|
| Brokers | 3 |
| Replication Factor | 3 |
| Partitions per Topic | 6 |
| Min ISR | 2 |
| Retention | 7 days |
| Compression | snappy |

---

# Event Schema

# OrderCreated Event

```json
{
  "eventId": "uuid",
  "eventType": "OrderCreated",
  "orderId": "uuid",
  "customerId": "uuid",
  "amount": 1200,
  "createdAt": "timestamp"
}
```

---

# CQRS Design

# Write Side

- normalized PostgreSQL
- transactional writes
- ACID guarantees

# Read Side

- denormalized projections
- optimized queries
- eventually consistent

---

# Event Flow

```text
Order Service
    ↓
Kafka Topic
    ↓
Payment Service
    ↓
Notification Service
```

---

# Kafka Reliability Concepts

| Feature | Purpose |
|---|---|
| ISR | Durability |
| Acks=all | Stronger consistency |
| Idempotent Producer | Duplicate prevention |
| Retry | Fault tolerance |
| Consumer Offsets | Recovery |

---

# Consistency Model

# Eventual Consistency

The read model may temporarily lag behind writes.

Tradeoff:
- higher scalability
- asynchronous processing
- lower latency

---

# Performance Goals

| Metric | Target |
|---|---|
| Event Throughput | 50K/min |
| Consumer Lag | <10 sec |
| Partition Rebalance | <30 sec |
| Producer Latency | <50ms |

---

# PROJECT 3 — DISTRIBUTED COMMERCE PLATFORM

# Goals

Understand:
- Saga
- CDC
- Debezium
- distributed transactions
- Outbox Pattern
- resiliency
- fault tolerance

---

# High-Level Architecture

```text
Order Service
    ↓
PostgreSQL
    ↓
Outbox Table
    ↓
Debezium
    ↓
Kafka
    ↓
Consumers
```

---

# Saga Workflow

```text
Order Created
    ↓
Payment Initiated
    ↓
Inventory Reserved
    ↓
Shipping Created
```

Rollback Flow:

```text
Inventory Failure
    ↓
Payment Compensation
    ↓
Order Cancelled
```

---

# Outbox Pattern

# Problem

Avoid:

```text
DB Write Success
BUT
Kafka Publish Failure
```

---

# Solution

Store events inside DB transaction.

Debezium streams them later.

---

# Outbox Schema

```sql
CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    aggregate_type VARCHAR(100),
    aggregate_id UUID,
    event_type VARCHAR(100),
    payload JSONB,
    created_at TIMESTAMP
);
```

---

# CDC Pipeline

```text
PostgreSQL WAL
      ↓
Debezium Connector
      ↓
Kafka Connect
      ↓
Kafka Topics
      ↓
Consumers
```

---

# Reliability Engineering

# Retry Strategy

| Retry Type | Use Case |
|---|---|
| Immediate Retry | Temporary network failure |
| Exponential Backoff | External service overload |
| Dead Letter Queue | Poison messages |
| Circuit Breaker | Cascading failures |

---

# Resilience Patterns

| Pattern | Purpose |
|---|---|
| Retry | Recover transient failures |
| Circuit Breaker | Prevent overload |
| Bulkhead | Isolation |
| Timeout | Avoid resource exhaustion |
| DLQ | Failed event handling |

---

# Observability Architecture

# Metrics

Use:
- Prometheus
- Grafana

Track:
- API latency
- DB latency
- Kafka lag
- retry counts
- failure rates

---

# Logging

Use:
- structured JSON logs
- correlation IDs
- distributed tracing

---

# Distributed Tracing

Use:
- OpenTelemetry
- Jaeger

Trace:
- request lifecycle
- event propagation
- retries
- failures

---

# Security Architecture

# Authentication

- JWT
- OAuth2

# Authorization

- RBAC
- service-to-service auth

# Encryption

- TLS
- encrypted DB connections

---

# Deployment Architecture

# Local Development

Use:
- Docker Compose

Services:
- PostgreSQL
- Kafka
- Zookeeper
- Kafka Connect
- Redis
- Grafana
- Prometheus
- Debezium

---

# Kubernetes Deployment

Optional advanced phase.

Use:
- StatefulSets
- Deployments
- ConfigMaps
- Secrets
- Horizontal Pod Autoscaler

---

# Scaling Strategies

# Horizontal Scaling

Scale:
- stateless services
- Kafka consumers
- read replicas

---

# Vertical Scaling

Increase:
- DB memory
- Kafka broker memory
- CPU resources

---

# Bottleneck Analysis

| Component | Likely Bottleneck |
|---|---|
| PostgreSQL | Write throughput |
| Kafka | Network I/O |
| Consumers | Processing latency |
| Redis | Hot keys |

---

# Chaos Engineering Scenarios

Simulate:

- Kafka broker crash
- DB restart
- network partition
- replica lag
- slow consumers
- message duplication
- service downtime

Observe:
- recovery behavior
- consistency tradeoffs
- failover timing

---

# Final Engineering Deliverables

# Technical Deliverables

- distributed microservices
- Kafka cluster
- PostgreSQL replication
- Debezium CDC pipeline
- CQRS
- Saga implementation
- Outbox pattern
- distributed tracing
- resiliency patterns

---

# Documentation Deliverables

Document:

- architecture diagrams
- consistency models
- partitioning strategy
- scaling strategy
- retry strategy
- failure scenarios
- recovery behavior
- topology diagrams
- TPS/QPS benchmarks
- CAP decisions
- PACELC decisions

---

# Final Outcome

After implementing all projects, you will deeply understand:

## Database Engineering

- WAL
- MVCC
- indexing
- replication
- transactions
- partitioning

## Distributed Systems

- CAP theorem
- PACELC
- eventual consistency
- consensus concepts
- retries
- partial failures

## Streaming Systems

- Kafka internals
- partitions
- replication
- consumer groups
- Kafka Streams
- CDC

## Enterprise Architecture

- CQRS
- Saga
- Outbox Pattern
- resiliency patterns
- distributed transactions
- observability

This is genuinely senior-level backend and distributed systems engineering knowledge.

