# Week 9 — Kafka Architecture, Batch Processing & Object Stores

> **Phase 3 | Dates: Jul 13–17 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.11 (REWRITTEN) — Batch Processing · Object Stores · DataFrames · ML Data Pipelines**
> **Engines: 5-broker KRaft Kafka cluster (Mon–Thu) · SQL Server as Kafka Consumer + Azure Event Hubs (Friday)**
> **Target: 500K events/min throughput · ISR health verified · Segment file internals decoded**

---

## C4 Architecture Diagrams
> 📄 **Colorful PDF:** `week9_c4_diagrams.pdf`

---

### Diagram 1 — C4 Context: Week 9 Lab System

```
  Phase 3 Stack — 5-Broker KRaft Kafka Cluster (major change from Week 3's 3-broker)

  ┌────────────────────────────────────────────────────────────────────────┐
  │  Docker Compose — Week 9 (Phase 3 begins)                             │
  │                                                                        │
  │  kafka-1..5   KRaft · RF=3 · 48 partitions · 3 GB each = 15 GB      │
  │  schema-registry  Confluent · :8081 · 1 GB                           │
  │  kafka-connect    Debezium 2.6 · :8083 · 2 GB                        │
  │  kafka-ui         Provectuslabs · :8080                               │
  │  prometheus + grafana  Kafka JMX metrics · lag dashboards             │
  │                                                                        │
  │  PostgreSQL 16 (Patroni HA — from Phase 1)                           │
  │  Debezium connector: reads pg_wal → publishes to Kafka topics         │
  │                                                                        │
  │  SQL Server Friday:                                                    │
  │  Spring Boot Kafka consumer writes to SQL Server dbo.events           │
  │  Azure Event Hubs (Kafka-compatible API) conceptual comparison        │
  │                                                                        │
  │  RAM: Kafka×5=15GB + PG×3=18GB + Schema Registry=1GB                 │
  │       Kafka Connect=2GB + Monitoring=2GB ≈ 38GB / 48GB               │
  └────────────────────────────────────────────────────────────────────────┘
```

---

### Diagram 2 — DDIA Ch.11 Batch Processing (Rewritten): Object Stores vs Local Disk

```
  DDIA Ch.11 NEW — Object Stores as Primary Storage for Analytics

  Traditional batch (MapReduce, HDFS era):
  ├── Data stored on same machines as compute (data locality)
  ├── MapReduce moves compute to data → minimise network
  ├── HDFS: data replicated across compute nodes
  └── Problem: must provision storage AND compute together

  Modern batch (Cloud Native):
  ┌────────────────────────────────────────────────────────────────────┐
  │  Data in Object Store (S3 / Azure Blob / GCS)                     │
  │  ├── Unlimited capacity, pay per GB stored                        │
  │  ├── 99.999999999% durability (11 nines)                          │
  │  ├── Parquet / ORC / Avro files (columnar for analytics)          │
  │  └── Accessed via REST API (no data locality)                     │
  │                                                                    │
  │  Compute (Spark / Flink / dbt) scales independently:              │
  │  ├── Spin up 100-node Spark cluster → read from S3 → compute     │
  │  ├── Spin down when done (no idle compute cost)                   │
  │  └── Network bandwidth replaces disk I/O (S3 is fast enough)     │
  │                                                                    │
  │  Your study mapping:                                               │
  │  Phase 1 PG: OLTP (system of record, row-oriented)                │
  │  Phase 3 Kafka: streaming (event log, time-ordered)               │
  │  Future: Parquet on S3 → ClickHouse / Spark (analytics)          │
  └────────────────────────────────────────────────────────────────────┘

  DataFrames (DDIA Ch.11 NEW section):
  ├── DataFrame = named columns, heterogeneous types, lazy evaluation
  ├── Apache Arrow: in-memory columnar format (zero-copy between systems)
  ├── Pandas → PyArrow → Parquet on S3 → Spark reads
  ├── vs SQL: DataFrames are code-first, SQL is declarative
  └── Your capstone future: Kafka → Flink → Parquet on S3 → Spark ML
```

---

### Diagram 3 — Kafka Log Internals

```
  DDIA Ch.11 — "The Log" (Kafka internals)

  Topic partition = append-only log file:
  ┌────────────────────────────────────────────────────────────────────┐
  │  /var/lib/kafka/data/payments-3/                                  │
  │  ├── 00000000000000000000.log      (data: messages)               │
  │  ├── 00000000000000000000.index    (offset → file position)       │
  │  ├── 00000000000000000000.timeindex(timestamp → offset)           │
  │  ├── 00000000000000131072.log      (second segment, starts at 131072)│
  │  └── ...                                                          │
  │                                                                    │
  │  Message format (Kafka record batch):                             │
  │  [batch_length][magic][crc][attributes][timestamp_delta]          │
  │  [offset_delta][key_length][key][value_length][value][headers]    │
  │                                                                    │
  │  Segment rollover: log.segment.bytes=1073741824 (1GB default)    │
  │  Retention: log.retention.hours=168 (7 days)                     │
  │  Compaction: log.cleanup.policy=compact (for KTable topics)       │
  └────────────────────────────────────────────────────────────────────┘

  ISR (In-Sync Replicas):
  ┌────────────────────────────────────────────────────────────────────┐
  │  For partition X (RF=3):                                          │
  │  Leader: broker-1 (handles all reads + writes for this partition) │
  │  ISR:    [broker-1, broker-2, broker-3] initially               │
  │                                                                    │
  │  If broker-3 falls behind (replica.lag.time.max.ms exceeded):    │
  │  ISR shrinks: [broker-1, broker-2]                               │
  │  min.insync.replicas=2: acks=all still works (2 of 2 ack)        │
  │  min.insync.replicas=3: producer BLOCKS (only 2 in ISR) ❌       │
  │                                                                    │
  │  Alert: ISR shrink → check consumer lag → check broker health    │
  └────────────────────────────────────────────────────────────────────┘

  Producer throughput tuning:
  ├── batch.size=65536         (64KB batch before send)
  ├── linger.ms=5              (wait 5ms to fill batch)
  ├── compression.type=snappy  (2-4× size reduction)
  ├── acks=all                 (durability: wait all ISR)
  └── buffer.memory=33554432   (32MB send buffer)
```

---

### Diagram 4 — 500K Events/min Benchmark Architecture

```
  Week 9 Benchmark Target: 500K events/min through 5-broker Kafka

  ┌────────────────────────────────────────────────────────────────────┐
  │  Producer (Spring Boot × 4 instances)                             │
  │  ├── PaymentEvent Avro records                                    │
  │  ├── batch.size=65536, linger.ms=5, snappy                       │
  │  ├── 4 threads × 4 instances = 16 concurrent producers           │
  │  └── Target: 8,333 events/sec = 500K/min                         │
  │                                                                    │
  │         topic: payment-events (48 partitions, RF=3)              │
  │                                                                    │
  │  Kafka Cluster (5 brokers, KRaft, RF=3):                         │
  │  ├── kafka-1..5 on same Docker network                            │
  │  ├── 48 partitions: ~10 partitions per broker                    │
  │  ├── Controller quorum: {1,2,3} (configurable)                   │
  │  └── No Zookeeper (KRaft = Raft built into Kafka brokers)        │
  │                                                                    │
  │  Consumer (Spring Boot × 2 instances)                             │
  │  ├── Consumer group: payment-processors                           │
  │  ├── max.poll.records=500                                         │
  │  ├── 24 consumers × 2 instances = 48 threads (1 per partition)   │
  │  └── Commits every 100ms (enable.auto.commit=false)              │
  │                                                                    │
  │  Grafana: Kafka JMX metrics                                       │
  │  ├── MessagesInPerSec (target: 8333/sec)                         │
  │  ├── BytesInPerSec (watch for saturation)                        │
  │  ├── UnderReplicatedPartitions (target: 0)                       │
  │  └── ConsumerLag (target: < 2s = 16,666 messages at 8333/sec)   │
  └────────────────────────────────────────────────────────────────────┘
```

---

### Diagram 5 — PostgreSQL vs SQL Server Week 9

```
  ┌──────────────────────────┬─────────────────────────┬────────────────────────┐
  │  Concept                 │  PostgreSQL + Kafka      │  SQL Server 2022       │
  ├──────────────────────────┼─────────────────────────┼────────────────────────┤
  │  Kafka producer          │  Spring Boot KafkaTemplate│ Spring Boot KafkaTemplate│
  │                          │  (identical Java code)   │  ← SAME                │
  │  Kafka consumer          │  @KafkaListener          │  @KafkaListener         │
  │                          │  writes to PG            │  ← writes to SQL Server │
  │  Batch processing        │  Kafka Streams / Flink   │  Azure Stream Analytics │
  │  Object store            │  S3 via MinIO (local)    │  Azure Blob Storage     │
  │  Columnar format         │  Parquet (via Arrow)     │  Parquet (via Arrow)    │
  │  DataFrame               │  PySpark / Pandas        │  Azure Synapse / Fabric │
  │  Bulk insert             │  COPY (fastest in PG)    │  BCP / BULK INSERT      │
  │  Event Hubs Kafka API    │  Not applicable          │  Azure Event Hubs       │
  │                          │                          │  (drop-in Kafka API)    │
  │  Avro schema             │  Confluent Registry      │  Azure Schema Registry  │
  │  ML training pipeline    │  PG → Kafka → Parquet/S3 │  SQL Server → ADF       │
  │  Week 9 SQL coverage     │  100%                    │  ~75% ✅                │
  │  Key gap                 │  Kafka native            │  Azure Event Hubs needed│
  │                          │                          │  for Kafka-compat API   │
  └──────────────────────────┴─────────────────────────┴────────────────────────┘
```

---

## Table of Contents
1. [Weekly Schedule](#1-weekly-schedule)
2. [Monday — Batch Processing Theory + Kafka Setup (30m+30m)](#2-monday)
3. [Tuesday — Kafka Internals: Segments + ISR (30m+30m)](#3-tuesday)
4. [Wednesday — Producer Tuning + DataFrames (30m+30m)](#4-wednesday)
5. [Thursday — Full Lab: 500K Events/min Benchmark (60m)](#5-thursday)
6. [Friday — SQL Server as Kafka Consumer (60m)](#6-friday)
7. [Key Tradeoffs](#7-key-tradeoffs)
8. [Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬──────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                     │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Monday  │  30m + 30m     │  DDIA Ch.11: object stores, DataFrames, ML   │
│          │                │  Lab: 5-broker KRaft cluster setup           │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Tuesday │  30m + 30m     │  Kafka log segments · ISR health · retention │
│          │                │  Lab: decode .log .index .timeindex files    │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Wednesday│ 30m + 30m     │  Producer tuning: batch.size/linger.ms/snappy│
│           │               │  Lab: A/B test: defaults vs tuned producer   │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Thursday│  60m lab       │  500K events/min benchmark + ISR monitoring  │
│          │                │  Kill 1 broker → ISR shrink → recovery       │
├──────────┼────────────────┼──────────────────────────────────────────────┤
│  Friday  │  60m SQL Server│  Spring Boot Kafka consumer → SQL Server     │
│          │                │  BULK INSERT vs individual inserts comparison │
└──────────┴────────────────┴──────────────────────────────────────────────┘
```

---

## 2. Monday — Batch Processing + Kafka Setup

### Theory (30 min)

DDIA 2nd edition completely rewrites Ch.11, de-emphasising MapReduce (which is now legacy technology) and adding detailed coverage of Object Stores (S3, GCS, Azure Blob) as the primary storage layer for modern analytics pipelines.

The key architectural shift: **S3 as the primary analytics store, not HDFS.** In 2010, Hadoop's value was data locality — run compute on the same machines as storage. In 2024, S3 provides virtually unlimited storage at $0.023/GB with network bandwidth so high (10+ Gbps per node) that data locality is irrelevant. This changes everything: separate your compute cluster (Spark, Flink) from your storage (S3), scale each independently.

### Lab (30 min) — 5-Broker Kafka Setup

```yaml
# docker-compose.yml excerpt — 5-broker KRaft
x-kafka-common: &kafka-common
  image: confluentinc/cp-kafka:7.6.0
  networks: [ddia-net]
  environment:
    KAFKA_PROCESS_ROLES: 'broker,controller'
    KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093,4@kafka-4:9093,5@kafka-5:9093'
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT'
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
    KAFKA_DEFAULT_REPLICATION_FACTOR: 3
    KAFKA_MIN_INSYNC_REPLICAS: 2
    KAFKA_NUM_PARTITIONS: 48
    KAFKA_LOG_RETENTION_MS: 604800000
    KAFKA_COMPRESSION_TYPE: snappy
    CLUSTER_ID: 'Phase3Cluster001'
  deploy: { resources: { limits: { memory: 3G } } }

services:
  kafka-1:
    <<: *kafka-common
    container_name: kafka-1
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka-1:9092'
    ports: ["9092:9092"]
  # Repeat for kafka-2..5 with NODE_ID 2-5
```

```bash
docker compose up kafka-1 kafka-2 kafka-3 kafka-4 kafka-5 schema-registry \
  kafka-connect kafka-ui -d

# Verify 5-broker cluster
docker exec kafka-1 kafka-broker-api-versions \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 2>/dev/null | \
  grep -c "brokers:"

# Create payment-events topic (48 partitions, RF=3)
docker exec kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --create --topic payment-events \
  --partitions 48 --replication-factor 3 \
  --config compression.type=snappy \
  --config retention.ms=604800000

# Verify topic and partition distribution
docker exec kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe --topic payment-events | head -20
# Each partition should have: Leader on one broker, replicas on 2 others
```

---

## 3. Tuesday — Kafka Internals: Segments + ISR

```bash
# ① Examine raw Kafka log segment files
docker exec -it kafka-1 bash

# Find a partition directory
ls /var/lib/kafka/data/payment-events-0/
# 00000000000000000000.log       ← raw message data
# 00000000000000000000.index     ← sparse offset index
# 00000000000000000000.timeindex ← timestamp → offset mapping

# Dump log segment (kafka-dump-log tool)
kafka-dump-log \
  --files /var/lib/kafka/data/payment-events-0/00000000000000000000.log \
  --print-data-log 2>/dev/null | head -20
# Shows: offset, timestamp, key size, value size, compression

# ② ISR health check
docker exec kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe --topic payment-events | \
  awk '/Isr:/ {split($0,a,"Isr: "); print a[2]}' | sort | uniq -c
# All partitions should show ISR with 3 replicas

# Check UnderReplicatedPartitions metric
docker exec kafka-1 kafka-run-class kafka.tools.JmxTool \
  --object-name kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions \
  --jmx-url service:jmx:rmi:///jndi/rmi://kafka-1:9999/jmxrmi \
  --one-time true 2>/dev/null | tail -3
# Target: 0 under-replicated partitions

# ③ Kill 1 broker, observe ISR shrink
docker stop kafka-5

sleep 10  # Wait for replica.lag.time.max.ms (default 10s)

docker exec kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe --topic payment-events | grep "Isr:" | \
  awk '{print $NF}' | grep -c "^[^,]*$"
# ISR now has 2 replicas instead of 3 on kafka-5-led partitions

# min.insync.replicas=2: still works (2 of 2 remaining ack) ✅
# min.insync.replicas=3: would break (only 2 replicas available) ❌

docker start kafka-5  # Kafka-5 rejoins, ISR restored
```

---

## 4. Wednesday — Producer Tuning

```bash
# A/B Test: default producer vs tuned producer
# Measure: events/sec for 60 seconds each

# ① DEFAULT producer settings
docker exec kafka-1 kafka-producer-perf-test \
  --topic payment-events \
  --num-records 1000000 \
  --record-size 128 \
  --throughput -1 \
  --producer-props \
    bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
    acks=all \
    compression.type=none \
    batch.size=16384 \
    linger.ms=0 \
  2>&1 | tail -1
# Note: events/sec, MB/sec

# ② TUNED producer settings
docker exec kafka-1 kafka-producer-perf-test \
  --topic payment-events \
  --num-records 1000000 \
  --record-size 128 \
  --throughput -1 \
  --producer-props \
    bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
    acks=all \
    compression.type=snappy \
    batch.size=65536 \
    linger.ms=5 \
    buffer.memory=33554432 \
  2>&1 | tail -1
# Compare: typically 3-5× higher throughput with tuning
```

---

## 5. Thursday — 500K Events/min Benchmark

```bash
# Target: 500K events/min = 8333 events/sec sustained

# ① Start sustained load
docker exec -d kafka-1 kafka-producer-perf-test \
  --topic payment-events \
  --num-records 10000000 \
  --record-size 256 \
  --throughput 8333 \
  --producer-props \
    bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
    acks=all compression.type=snappy \
    batch.size=65536 linger.ms=5 &

# ② Monitor in Grafana (import Kafka dashboard ID: 7589)
echo "Grafana: http://localhost:3000"
echo "Kafka UI: http://localhost:8080"

# ③ While producing, kill broker-3 (chaos)
sleep 60
docker stop kafka-3
echo "Broker-3 killed at $(date)"

# Watch ISR shrink and recover
watch -n 2 'docker exec kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe --topic payment-events 2>/dev/null | \
  grep "UnderReplicated" | wc -l'

docker start kafka-3  # Rejoin — ISR restores as it catches up

# ④ Consumer throughput
docker exec kafka-1 kafka-consumer-perf-test \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --topic payment-events \
  --messages 500000 \
  --threads 8 \
  2>&1 | tail -3

# ⑤ Save results
cat > C:\ddia-study\week9\results\benchmark_500k.txt << 'EOF'
Week 9 — 500K Events/min Kafka Benchmark
==========================================
Producer throughput:  ___ events/sec  (target: 8333)
Consumer throughput:  ___ events/sec
MB/sec produced:      ___ MB/sec
MB/sec consumed:      ___ MB/sec
ISR shrink (broker kill): Yes / No
ISR recovery time:    ___ seconds
UnderReplicatedPartitions peak: ___
Consumer lag peak:    ___ messages
EOF
```

---

## 6. Friday — SQL Server as Kafka Consumer

```java
// Spring Boot: Kafka consumer writes to SQL Server
// application.yml
spring:
  datasource:
    url: jdbc:sqlserver://localhost:1433;databaseName=ddia_lab
    username: sa
    password: Ddia@Lab2025!
  kafka:
    bootstrap-servers: kafka-1:9092,kafka-2:9092,kafka-3:9092
    consumer:
      group-id: sqlserver-sink
      auto-offset-reset: earliest
      max-poll-records: 500

// PaymentEventConsumer.java
@Component
public class PaymentEventConsumer {

    @KafkaListener(topics = "payment-events", containerFactory = "batchFactory")
    public void consumeBatch(List<ConsumerRecord<String, PaymentEvent>> records) {
        // Bulk insert into SQL Server for efficiency
        List<SqlParameterSource> params = records.stream()
            .map(r -> new MapSqlParameterSource()
                .addValue("event_id",    r.value().getEventId())
                .addValue("account_id",  r.value().getAccountId())
                .addValue("amount",      r.value().getAmount())
                .addValue("event_type",  r.value().getEventType())
                .addValue("occurred_at", r.value().getOccurredAt()))
            .collect(Collectors.toList());

        // Batch insert (SQL Server: SqlParameterSource batch)
        namedJdbc.batchUpdate(
            "INSERT INTO dbo.payment_events " +
            "(event_id, account_id, amount, event_type, occurred_at) " +
            "VALUES (:event_id, :account_id, :amount, :event_type, :occurred_at) " +
            "ON CONFLICT DO NOTHING",  // idempotency
            params.toArray(new SqlParameterSource[0])
        );
        log.info("Bulk inserted {} events to SQL Server", records.size());
    }
}
```

```sql
-- SQL Server: receive Kafka events
USE ddia_lab; GO

CREATE TABLE dbo.payment_events (
    event_id    UNIQUEIDENTIFIER PRIMARY KEY,
    account_id  BIGINT           NOT NULL,
    amount      DECIMAL(20,6)    NOT NULL,
    event_type  VARCHAR(50)      NOT NULL,
    occurred_at DATETIME2        NOT NULL,
    received_at DATETIME2        NOT NULL DEFAULT SYSDATETIME()
); GO

-- Bulk insert performance test
-- Individual inserts (slow)
DECLARE @start DATETIME2 = SYSDATETIME();
-- ... 1000 individual INSERTs ...
SELECT DATEDIFF(MS, @start, SYSDATETIME()) AS individual_ms;

-- BULK INSERT (fast - similar to PostgreSQL COPY)
BULK INSERT dbo.payment_events
FROM 'C:\temp\payment_events.csv'
WITH (FIELDTERMINATOR=',', ROWTERMINATOR='\n', FIRSTROW=2);

-- BCP command line equivalent:
-- bcp ddia_lab.dbo.payment_events in payment_events.csv
--   -S localhost -U sa -P "Ddia@Lab2025!" -c -t","

-- Monitor consumer lag by comparing event timestamps
SELECT
    DATEDIFF(SECOND, MIN(occurred_at), MAX(received_at)) AS lag_seconds,
    COUNT(*) AS events_received,
    MAX(received_at) AS last_received
FROM dbo.payment_events;
GO
```

---

## 7. Key Tradeoffs

**5 brokers (RF=3) tolerates 2 broker failures for any partition.** With RF=3 and 5 brokers, every partition has its leader and 2 replicas spread across 3 different brokers. Losing 2 brokers (2 of 5) still maintains quorum for all partitions. Losing 3 brokers = potential data loss (RF=3 means max 2 replicas can fail). For production: RF=3 is the minimum. For financial data: consider RF=5.

**linger.ms and batch.size trade latency for throughput.** `linger.ms=0` (default): producer sends immediately → low latency, low throughput. `linger.ms=5`: wait 5ms for more records → batch fills → snappy compression → 3-5× throughput improvement. The 5ms latency is invisible in most OLTP flows but dramatically improves Kafka efficiency. For a payment event stream (500K/min), the latency is acceptable.

**Object stores (S3) have replaced HDFS for modern analytics.** DDIA Ch.11: "The dominant storage layer for new analytics systems is object storage, not HDFS." S3 is cheaper, simpler to operate, and practically unlimited. The loss is data locality — but with modern network bandwidth (10+ Gbps), this is no longer a meaningful constraint. Design new analytics pipelines for object stores from day one.

**SQL Server as a Kafka consumer works identically to PostgreSQL.** Both use the same Spring Boot `@KafkaListener` code. The difference is the sink (JDBC URL, SQL dialect). SQL Server's `BULK INSERT` and BCP are the equivalent of PostgreSQL's `COPY` — both are orders of magnitude faster than individual INSERTs for batch loading.

---

## 8. Self-Assessment

1. Kafka partition leadership: partition 0 has Leader=broker-2, ISR=[1,2,3]. Broker-3 falls behind `replica.lag.time.max.ms`. What happens to the ISR? With `min.insync.replicas=2`, can producers still write? What if `min.insync.replicas=3`?

2. Explain the difference between `linger.ms=0` and `linger.ms=5` for a producer sending 8333 records/second. Draw the batching behaviour for each. Which is correct for 500K events/min at snappy compression?

3. DDIA says object stores (S3) have replaced HDFS. Explain the architectural trade-off: what did HDFS optimise for (data locality) and why is that optimisation no longer necessary?

4. Your Kafka topic `payment-events` has 48 partitions, RF=3, on a 5-broker cluster. How many partitions does each broker lead (approximately)? How many partition replicas does each broker store?

5. You want to replay all payment events from the last 7 days into SQL Server after a disaster. What two Kafka configurations make this possible? Walk through the consumer configuration needed.

---

## 9. Further Reading

| Pages | Topic |
|---|---|
| Ch.11 pp.461–520 | Batch Processing (rewritten for 2nd ed) |
| Ch.11 pp.461–470 | Object stores vs local disk (NEW) |
| Ch.11 pp.480–490 | DataFrames and Arrow (NEW) |
| Ch.11 pp.490–500 | ML training data pipelines (NEW) |

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/) — producer configs, log segment internals
- [Confluent Kafka Internals](https://developer.confluent.io/courses/architecture/get-started/) — free course on Kafka internals
- [Apache Arrow](https://arrow.apache.org/) — columnar in-memory format, zero-copy
- [Apache Parquet](https://parquet.apache.org/) — columnar file format for S3
- [KRaft (Kafka without Zookeeper)](https://developer.confluent.io/learn/kraft/) — KIP-500 design
- **"Kafka: The Definitive Guide 2nd Ed"** — Narkhede, Shapira, Palino — Ch.3 (producers), Ch.5 (internals)

**Next Week Preview:** Week 10 — DDIA Ch.12 Stream Processing: Kafka Streams DSL, all 3 join types, tumbling/hopping/session/sliding windows, exactly-once v2 processing. Fraud detection pipeline with < 500ms alert latency. SQL Server Temporal Tables and Change Tracking as stream analogs.
