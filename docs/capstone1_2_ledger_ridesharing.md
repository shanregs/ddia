# Capstone 1 — High-Throughput Financial Ledger System

> **Week 11 | Jul 26 – Aug 1 | Target: 20K TPS writes / 80K QPS reads / p99 < 40ms**

---

## Table of Contents

1. [Why This Is Hard](#1-why-this-is-hard)
2. [Architecture Design](#2-architecture-design)
3. [C4 Diagrams](#3-c4-diagrams)
4. [Data Model & Partitioning](#4-data-model--partitioning)
5. [Infra Setup — Full Stack](#5-infra-setup--full-stack)
6. [Implementation Guide](#6-implementation-guide)
7. [Kafka Streams Fraud Detection](#7-kafka-streams-fraud-detection)
8. [Chaos Engineering Scenarios](#8-chaos-engineering-scenarios)
9. [Benchmark Targets & Validation](#9-benchmark-targets--validation)
10. [ADRs](#10-adrs)
11. [Deliverables Checklist](#11-deliverables-checklist)
12. [Further Reading](#12-further-reading)

---

## 1. Why This Is Hard

```
┌──────────────────────────────────────────────────────────────────┐
│              Financial Ledger — Core Challenges                  │
│                                                                  │
│  CHALLENGE 1: No double-spend under concurrent load             │
│  100 concurrent debit requests on a $50 balance                 │
│  → Exactly 50 must succeed, 50 must fail                        │
│  → Optimistic locking + MVCC + version column                   │
│                                                                  │
│  CHALLENGE 2: Idempotency across retries                        │
│  Payment API called twice (network retry) → debit once          │
│  → idempotency_key: UUID per payment intent                     │
│  → Check before write; return same result on duplicate          │
│                                                                  │
│  CHALLENGE 3: Event-sourced audit trail                         │
│  Every balance change must be auditable                         │
│  → ledger_entries: append-only, immutable, event-sourced        │
│  → Balance can be recomputed from ledger at any point           │
│                                                                  │
│  CHALLENGE 4: Sub-40ms p99 at 20K TPS                          │
│  20K transactions/sec × 2 DB writes each = 40K writes/sec       │
│  → Hash partitioning (8 shards), covering indexes               │
│  → HikariCP pool sizing, read replica routing                   │
│                                                                  │
│  CHALLENGE 5: Real-time fraud detection < 500ms                 │
│  Kafka Streams tumbling 1-min window                            │
│  Flag accounts with >10 transactions per minute                 │
└──────────────────────────────────────────────────────────────────┘
```

---

## 2. Architecture Design

### 2.1 System Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                Financial Ledger — Full Architecture              │
│                                                                  │
│  Client requests → API Gateway (Kong) → HAProxy :5000            │
│                                                                  │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐             │
│  │ AccountSvc  │  │PaymentSvc   │  │ LedgerSvc   │             │
│  │ Balance     │  │Debit/Credit │  │ Event Store │             │
│  │ CRUD        │  │Idempotency  │  │ Audit Trail │             │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘             │
│         │                │                │                     │
│         └────────────────┴────────────────┘                     │
│                          │ JDBC (write: :5000, read: :5001)      │
│  ┌───────────────────────▼───────────────────────────────────┐  │
│  │  Patroni HA Cluster (Primary + 2 Replicas)               │  │
│  │  accounts:      HASH partition × 8  (fillfactor=70)      │  │
│  │  ledger_entries: RANGE monthly      (fillfactor=100)      │  │
│  │  outbox_events: append-only                               │  │
│  └───────────────────────┬───────────────────────────────────┘  │
│                          │  WAL → pgoutput                      │
│  ┌───────────────────────▼───────────────────────────────────┐  │
│  │  Debezium CDC → Kafka (5 brokers, RF=3, 48 partitions)   │  │
│  └───────┬───────────────────────────────┬───────────────────┘  │
│          │                               │                      │
│  ┌───────▼──────────┐         ┌──────────▼──────────┐          │
│  │ Fraud Detection  │         │  Notification Svc   │          │
│  │ Kafka Streams    │         │  (email/SMS alerts)  │          │
│  │ Tumbling 1-min   │         │                     │          │
│  │ → fraud-alerts   │         └─────────────────────┘          │
│  └───────┬──────────┘                                           │
│          │                                                       │
│  ┌───────▼──────────┐  ┌──────────────────────────────────┐    │
│  │  ClickHouse      │  │  Observability Stack             │    │
│  │  Analytics OLAP  │  │  Prometheus + Grafana SLO        │    │
│  │  Monthly reports │  │  Jaeger distributed traces       │    │
│  └──────────────────┘  │  Loki structured logs            │    │
│                         └──────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────┘
```

---

## 3. C4 Diagrams

### 3.1 C4 Context

```
┌──────────────────────────────────────────────────────────────────┐
│  [Context] Financial Ledger Platform                             │
│                                                                  │
│  ┌──────────┐    ┌──────────────────────────────────────────┐   │
│  │ Merchant │───▶│  Financial Ledger Platform               │   │
│  │ (Person) │    │  Processes payments, maintains balances,  │   │
│  └──────────┘    │  detects fraud in real-time              │   │
│                  └──────────────────┬───────────────────────┘   │
│  ┌──────────┐                       │                           │
│  │ Bank     │◀──────────────────────┤ settlement events         │
│  │ (Partner)│                       │                           │
│  └──────────┘    ┌──────────────────▼───────────────────────┐   │
│                  │  Notification System (external)           │   │
│                  │  Email/SMS fraud alerts                   │   │
│                  └──────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────┘
```

### 3.2 C4 Container

```
┌──────────────────────────────────────────────────────────────────┐
│  [Containers] Financial Ledger Platform                          │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │  API Gateway (Kong)                                      │   │
│  │  Rate limiting, auth, TLS termination                    │   │
│  └────────────────┬─────────────────────────────────────────┘   │
│                   │                                              │
│    ┌──────────────┼────────────────┐                            │
│    ▼              ▼                ▼                            │
│  ┌────────┐  ┌──────────┐  ┌────────────┐                      │
│  │Account │  │Payment   │  │Ledger      │  Spring Boot 3.5     │
│  │Service │  │Service   │  │Service     │  Java 25             │
│  │:8081   │  │:8082     │  │:8083       │  HikariCP pool       │
│  └────┬───┘  └────┬─────┘  └────┬───────┘                      │
│       └───────────┴─────────────┘                               │
│                   │  write: HAProxy :5000 / read: :5001         │
│  ┌────────────────▼─────────────────────────────────────────┐   │
│  │  PostgreSQL Patroni HA  (Primary + Replica1 + Replica2)  │   │
│  │  Replication slot: debezium_slot                         │   │
│  └────────────────┬─────────────────────────────────────────┘   │
│                   │ WAL                                          │
│  ┌────────────────▼─────────────────────────────────────────┐   │
│  │  Debezium Connector → Kafka (5 brokers)                  │   │
│  │  Topics: ledger.accounts, ledger.ledger_entries,         │   │
│  │          ledger.outbox_events                            │   │
│  └────────┬────────────────────────────────────────────────┘    │
│           │                                                      │
│    ┌──────┴───────┐   ┌────────────────┐   ┌──────────────┐    │
│    │Fraud Detector│   │Notification Svc│   │ClickHouse    │    │
│    │(KStreams)    │   │(email/SMS)     │   │(Analytics)   │    │
│    └──────────────┘   └────────────────┘   └──────────────┘    │
└──────────────────────────────────────────────────────────────────┘
```

---

## 4. Data Model & Partitioning

```sql
-- ── ACCOUNTS: Hash × 8 ─────────────────────────────────────────
CREATE TABLE accounts (
    account_id  UUID         NOT NULL DEFAULT gen_random_uuid(),
    owner_id    UUID         NOT NULL,
    currency    CHAR(3)      NOT NULL DEFAULT 'INR',
    balance     NUMERIC(20,6) NOT NULL DEFAULT 0
                             CHECK (balance >= 0),
    version     BIGINT       NOT NULL DEFAULT 0,
    status      VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id)
) PARTITION BY HASH (account_id);

-- Create 8 hash partitions with fillfactor=70 (balance is updated frequently)
DO $$ BEGIN
    FOR i IN 0..7 LOOP
        EXECUTE format(
            'CREATE TABLE accounts_%s PARTITION OF accounts
             FOR VALUES WITH (MODULUS 8, REMAINDER %s)
             WITH (fillfactor=70)', i, i);
    END LOOP;
END $$;

-- Covering index: avoid heap fetch for balance lookup
CREATE INDEX idx_accounts_cover ON accounts(account_id)
    INCLUDE (balance, currency, version, status);

-- Autovacuum: aggressive for hot table
ALTER TABLE accounts SET (
    autovacuum_vacuum_scale_factor  = 0.01,
    autovacuum_analyze_scale_factor = 0.005
);

-- ── LEDGER ENTRIES: Range monthly, append-only ─────────────────
CREATE TABLE ledger_entries (
    entry_id        UUID         NOT NULL DEFAULT gen_random_uuid(),
    account_id      UUID         NOT NULL,
    transaction_id  UUID         NOT NULL,
    entry_type      VARCHAR(10)  NOT NULL CHECK (entry_type IN ('DEBIT','CREDIT')),
    amount          NUMERIC(20,6) NOT NULL CHECK (amount > 0),
    balance_after   NUMERIC(20,6) NOT NULL,
    idempotency_key UUID         NOT NULL,
    metadata        JSONB,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (entry_id, created_at)
) PARTITION BY RANGE (created_at);

-- Monthly partitions (append-only → fillfactor=100, BRIN index)
-- Create Jul 2025 – Dec 2025 partitions
DO $$ DECLARE
    start_d DATE := '2025-07-01';
    end_d   DATE;
BEGIN
    FOR i IN 0..5 LOOP
        end_d := start_d + INTERVAL '1 month';
        EXECUTE format(
            'CREATE TABLE ledger_entries_%s_%s
             PARTITION OF ledger_entries
             FOR VALUES FROM (%L) TO (%L)
             WITH (fillfactor=100)',
            to_char(start_d,'YYYY'), to_char(start_d,'MM'),
            start_d, end_d);
        EXECUTE format(
            'CREATE INDEX idx_ledger_%s_%s_brin
             ON ledger_entries_%s_%s USING BRIN(created_at)
             WITH (pages_per_range=32)',
            to_char(start_d,'YYYY'), to_char(start_d,'MM'),
            to_char(start_d,'YYYY'), to_char(start_d,'MM'));
        start_d := end_d;
    END LOOP;
END $$;

-- B-Tree for account_id lookup across partitions
CREATE INDEX idx_ledger_account ON ledger_entries(account_id, created_at DESC);

-- Global idempotency table (cross-partition uniqueness)
CREATE TABLE idempotency_keys (
    idempotency_key UUID        PRIMARY KEY,
    entry_id        UUID        NOT NULL,
    account_id      UUID        NOT NULL,
    result_payload  JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ── OUTBOX EVENTS ───────────────────────────────────────────────
CREATE TABLE outbox_events (
    event_id       UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(50) NOT NULL,
    aggregate_id   UUID        NOT NULL,
    event_type     VARCHAR(100) NOT NULL,
    payload        JSONB       NOT NULL,
    headers        JSONB,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

---

## 5. Infra Setup — Full Stack

**`C:\ddia-study\capstone1\docker\docker-compose.yml`** — combines Patroni HA (Week 3) + Kafka (Week 7) + CDC (Week 9) + Observability:

```yaml
version: '3.9'

networks:
  ledger-net:
    driver: bridge

services:
  # PostgreSQL Patroni HA (reuse Week 3 config)
  pg-primary:
    image: patroni/patroni:3.3.0
    container_name: c1-pg-primary
    networks: [ledger-net]
    volumes:
      - ./patroni/primary.yml:/etc/patroni/config.yml
      - pg_primary_data:/var/lib/postgresql/data
      - ./init-scripts:/docker-entrypoint-initdb.d
    ports: ["5432:5432","8008:8008"]
    deploy: { resources: { limits: { memory: 8G } } }

  pg-replica1:
    image: patroni/patroni:3.3.0
    container_name: c1-pg-replica1
    networks: [ledger-net]
    volumes:
      - ./patroni/replica.yml:/etc/patroni/config.yml
      - pg_replica1_data:/var/lib/postgresql/data
    ports: ["5433:5432","8009:8008"]

  haproxy:
    image: haproxy:2.9
    container_name: c1-haproxy
    networks: [ledger-net]
    volumes: [./haproxy/haproxy.cfg:/usr/local/etc/haproxy/haproxy.cfg:ro]
    ports: ["5000:5000","5001:5001","7000:7000"]

  # Kafka 5-broker KRaft (reuse Week 7 config)
  # [kafka-1..kafka-5, schema-registry, kafka-ui]

  # Debezium CDC
  kafka-connect:
    image: debezium/connect:2.6
    container_name: c1-connect
    networks: [ledger-net]
    environment:
      BOOTSTRAP_SERVERS: kafka-1:9092,kafka-2:9092,kafka-3:9092
      GROUP_ID: ledger-connect
      CONFIG_STORAGE_TOPIC: ledger-connect-configs
      OFFSET_STORAGE_TOPIC: ledger-connect-offsets
      STATUS_STORAGE_TOPIC: ledger-connect-status
    ports: ["8083:8083"]

  # ClickHouse for analytics
  clickhouse:
    image: clickhouse/clickhouse-server:24
    container_name: c1-clickhouse
    networks: [ledger-net]
    volumes: [clickhouse_data:/var/lib/clickhouse]
    ports: ["8123:8123","9000:9000"]
    deploy: { resources: { limits: { memory: 4G } } }

  # Observability
  prometheus:
    image: prom/prometheus:latest
    container_name: c1-prometheus
    networks: [ledger-net]
    volumes: [./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro]
    ports: ["9090:9090"]

  grafana:
    image: grafana/grafana:latest
    container_name: c1-grafana
    networks: [ledger-net]
    environment: { GF_SECURITY_ADMIN_PASSWORD: admin }
    ports: ["3000:3000"]

  jaeger:
    image: jaegertracing/all-in-one:latest
    container_name: c1-jaeger
    networks: [ledger-net]
    ports: ["16686:16686","4317:4317"]

  toxiproxy:
    image: ghcr.io/shopify/toxiproxy:2.9.0
    container_name: c1-toxiproxy
    networks: [ledger-net]
    ports: ["8474:8474","5555:5555"]

volumes:
  pg_primary_data: pg_replica1_data: clickhouse_data:
```

---

## 6. Implementation Guide

### 6.1 PaymentService — Core Ledger Logic

```java
@Service
@Slf4j
public class PaymentService {

    private final AccountRepository accountRepo;
    private final LedgerEntryRepository ledgerRepo;
    private final IdempotencyRepository idempotencyRepo;
    private final OutboxRepository outboxRepo;

    @Retryable(
        value  = OptimisticLockingFailureException.class,
        maxAttempts = 3,
        backoff = @Backoff(delay=50, multiplier=2, maxDelay=500, random=true)
    )
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public PaymentResult debitAccount(UUID accountId,
                                       BigDecimal amount,
                                       UUID idempotencyKey,
                                       String traceId) {
        // ① Idempotency check first (no lock acquired yet)
        return idempotencyRepo.findById(idempotencyKey)
            .map(existing -> existing.getResultPayload())
            .orElseGet(() -> executeDebit(accountId, amount,
                                          idempotencyKey, traceId));
    }

    private PaymentResult executeDebit(UUID accountId,
                                        BigDecimal amount,
                                        UUID idempotencyKey,
                                        String traceId) {
        // ② Load account (acquires row-level lock via @Version)
        Account account = accountRepo.findById(accountId)
            .orElseThrow(() -> new AccountNotFoundException(accountId));

        if (account.getStatus() != AccountStatus.ACTIVE)
            throw new AccountFrozenException(accountId);

        if (account.getBalance().compareTo(amount) < 0)
            throw new InsufficientFundsException(accountId, amount,
                account.getBalance());

        // ③ Apply debit (optimistic lock: version incremented)
        account.setBalance(account.getBalance().subtract(amount));
        accountRepo.save(account);  // throws OptimisticLockingFailureException if race

        // ④ Append ledger entry (immutable audit trail)
        LedgerEntry entry = LedgerEntry.builder()
            .accountId(accountId)
            .transactionId(UUID.randomUUID())
            .entryType(EntryType.DEBIT)
            .amount(amount)
            .balanceAfter(account.getBalance())
            .idempotencyKey(idempotencyKey)
            .metadata(Map.of("trace_id", traceId))
            .build();
        ledgerRepo.save(entry);

        // ⑤ Write idempotency record
        PaymentResult result = PaymentResult.success(entry);
        idempotencyRepo.save(IdempotencyKey.builder()
            .idempotencyKey(idempotencyKey)
            .entryId(entry.getEntryId())
            .accountId(accountId)
            .resultPayload(result)
            .build());

        // ⑥ Write outbox event (same transaction → Debezium picks up via WAL)
        outboxRepo.save(OutboxEvent.builder()
            .aggregateType("Account")
            .aggregateId(accountId)
            .eventType("PaymentDebited")
            .payload(Map.of(
                "entry_id",       entry.getEntryId(),
                "amount",         amount,
                "balance_after",  account.getBalance(),
                "idempotency_key", idempotencyKey,
                "trace_id",       traceId
            ))
            .headers(Map.of("trace_id", traceId))
            .build());

        log.info("Debit successful: acct={} amount={} balance={}",
            accountId, amount, account.getBalance());

        return result;
    }

    @Recover
    public PaymentResult handleMaxRetries(OptimisticLockingFailureException ex,
                                           UUID accountId, ...) {
        log.error("Max retries exceeded for account {}: {}", accountId, ex.getMessage());
        throw new PaymentConflictException("Concurrent modification — retry");
    }
}
```

### 6.2 OpenTelemetry Trace Propagation

```java
// Propagate trace_id through HTTP → Kafka → DB
@Configuration
public class ObservabilityConfig {

    @Bean
    public OpenTelemetry openTelemetry() {
        return OpenTelemetrySdk.builder()
            .setTracerProvider(SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(
                    OtlpGrpcSpanExporter.builder()
                        .setEndpoint("http://jaeger:4317")
                        .build()
                ).build())
                .build())
            .setPropagators(ContextPropagators.create(
                W3CTraceContextPropagator.getInstance()
            ))
            .build();
    }
}

// Kafka producer: inject trace context into headers
@Component
public class TracingKafkaProducerInterceptor
        implements ProducerInterceptor<String, Object> {

    @Override
    public ProducerRecord<String, Object> onSend(ProducerRecord<String, Object> record) {
        Span currentSpan = Span.current();
        if (currentSpan.getSpanContext().isValid()) {
            record.headers().add(
                "traceparent",
                currentSpan.getSpanContext().toString().getBytes()
            );
        }
        return record;
    }
}
```

---

## 7. Kafka Streams Fraud Detection

```java
@Configuration
public class FraudDetectionTopology {

    @Bean
    public KafkaStreams fraudStreams() {
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, PaymentDebitedEvent> payments = builder
            .stream("ledger.outbox_events",
                Consumed.with(Serdes.String(), paymentSerde)
                    .withTimestampExtractor(
                        (rec, prev) -> ((PaymentDebitedEvent)rec.value())
                            .getCreatedAt().toEpochMilli()
                    ));

        // ── TUMBLING 1-MIN: flag > 10 txns/account ────────────────
        payments
            .groupByKey()
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
            .count(Materialized.as("txn-count-store"))
            .toStream()
            .filter((wk, count) -> count > 10)
            .map((wk, count) -> KeyValue.pair(
                wk.key(),
                FraudAlert.builder()
                    .accountId(UUID.fromString(wk.key()))
                    .reason("HIGH_FREQUENCY")
                    .txnCount(count)
                    .windowStart(wk.window().startTime())
                    .build()
            ))
            .to("fraud-alerts", Produced.with(Serdes.String(), alertSerde));

        // ── SLIDING 5-MIN: velocity amount spike ──────────────────
        payments
            .groupByKey()
            .windowedBy(SlidingWindows.ofTimeDifferenceWithNoGrace(
                Duration.ofMinutes(5)))
            .aggregate(
                () -> BigDecimal.ZERO,
                (key, payment, total) -> total.add(payment.getAmount()),
                Materialized.<String, BigDecimal, WindowStore<Bytes, byte[]>>
                    as("velocity-store")
                    .withValueSerde(bigDecimalSerde)
            )
            .toStream()
            .filter((wk, total) ->
                total.compareTo(new BigDecimal("50000")) > 0)
            .map((wk, total) -> KeyValue.pair(
                wk.key(),
                FraudAlert.builder()
                    .accountId(UUID.fromString(wk.key()))
                    .reason("HIGH_VELOCITY")
                    .totalAmount(total)
                    .build()
            ))
            .to("fraud-alerts");

        Properties props = new Properties();
        props.put(APPLICATION_ID_CONFIG, "ledger-fraud-detector-v1");
        props.put(BOOTSTRAP_SERVERS_CONFIG,
            "kafka-1:9092,kafka-2:9092,kafka-3:9092");
        props.put(PROCESSING_GUARANTEE_CONFIG, EXACTLY_ONCE_V2);
        props.put(REPLICATION_FACTOR_CONFIG, 3);
        props.put(NUM_STREAM_THREADS_CONFIG, 4);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();
        return streams;
    }
}
```

---

## 8. Chaos Engineering Scenarios

```bash
# ═══════════════════════════════════════════════════════════════
# CHAOS 1: Patroni primary failover under 20K TPS load
# ═══════════════════════════════════════════════════════════════
# Start load
k6 run capstone1/scripts/payment_20k.js &
K6_PID=$!

# Kill primary after 60s
sleep 60
docker stop c1-pg-primary

# Observe:
# - HAProxy switches write to new leader (target: < 30s)
# - k6 error rate spike (expected: < 5% during failover)
# - k6 recovers automatically (HikariCP reconnects)
# Record: failover time, error rate, data loss (expect 0)

kill $K6_PID

# ═══════════════════════════════════════════════════════════════
# CHAOS 2: Concurrent double-spend attempt
# ═══════════════════════════════════════════════════════════════
# Create account with $50 balance
ACCT=$(curl -s -X POST http://localhost:8080/api/accounts \
  -d '{"initial_balance": 50.00}' | jq -r '.account_id')

# Fire 100 concurrent $1 debit requests
seq 1 100 | xargs -P 100 -I{} curl -s -X POST \
  http://localhost:8080/api/payments \
  -H 'Content-Type: application/json' \
  -d "{\"account_id\":\"$ACCT\",\"amount\":1.00,\"idempotency_key\":\"key-{}\"}" \
  -w "%{http_code}\n" | sort | uniq -c

# Expected result:
#   50 × HTTP 200 (success)
#   50 × HTTP 422 (insufficient funds)
# Final balance must be $0.00

curl http://localhost:8080/api/accounts/$ACCT | jq '.balance'
# Must output: 0.0 (not negative!) ✅

# ═══════════════════════════════════════════════════════════════
# CHAOS 3: Duplicate idempotency_key (retry simulation)
# ═══════════════════════════════════════════════════════════════
KEY=$(uuidgen)
# First call
curl -X POST http://localhost:8080/api/payments \
  -d "{\"account_id\":\"$ACCT\",\"amount\":10.00,\"idempotency_key\":\"$KEY\"}"

# Second call (same key) — must return same result, no second debit
curl -X POST http://localhost:8080/api/payments \
  -d "{\"account_id\":\"$ACCT\",\"amount\":10.00,\"idempotency_key\":\"$KEY\"}"

# Verify: balance only debited once

# ═══════════════════════════════════════════════════════════════
# CHAOS 4: Kafka broker failure (1 of 5)
# ═══════════════════════════════════════════════════════════════
docker stop kafka-3

# ISR shrinks to 2 → still meets min.insync.replicas=2
# Fraud detection continues (other brokers serve partitions)
# Restart and verify no fraud alerts lost:
docker start kafka-3

# ═══════════════════════════════════════════════════════════════
# CHAOS 5: Network delay to PostgreSQL (Toxiproxy)
# ═══════════════════════════════════════════════════════════════
curl -X POST http://localhost:8474/proxies \
  -d '{"name":"pg","listen":"0.0.0.0:5555","upstream":"c1-pg-primary:5432"}'

curl -X POST http://localhost:8474/proxies/pg/toxics \
  -d '{"name":"latency","type":"latency","attributes":{"latency":200,"jitter":50}}'

# Run k6 — observe circuit breaker activation at 200ms delay
k6 run --env PG_PORT=5555 capstone1/scripts/payment_20k.js

# Check Spring Boot actuator: circuit breaker state
curl http://localhost:8080/actuator/health | jq '.components.circuitBreakers'

# Remove toxic
curl -X DELETE http://localhost:8474/proxies/pg/toxics/latency
```

---

## 9. Benchmark Targets & Validation

```bash
# k6 payment benchmark — 20K TPS target
cat > capstone1/scripts/payment_20k.js << 'EOF'
import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

export let options = {
  stages: [
    { duration: '30s', target: 500  },
    { duration: '3m',  target: 2000 },  // 2000 VU × ~10 req/s = ~20K TPS
    { duration: '1m',  target: 5000 },  // spike
    { duration: '30s', target: 0    },
  ],
  thresholds: {
    http_req_duration: ['p(50)<5', 'p(99)<40'],  // p99 < 40ms
    http_req_failed:   ['<0.001'],               // < 0.1% errors
  },
};

export default function () {
  const payload = JSON.stringify({
    account_id: `00000000-0000-0000-0000-${String(Math.floor(Math.random() * 100000)).padStart(12, '0')}`,
    amount: (Math.random() * 100 + 1).toFixed(2),
    idempotency_key: uuidv4(),
  });

  const res = http.post('http://localhost:8080/api/payments', payload, {
    headers: { 'Content-Type': 'application/json' },
  });

  check(res, {
    'status 200 or 422': (r) => r.status === 200 || r.status === 422,
    'latency < 40ms':    (r) => r.timings.duration < 40,
  });
}
EOF

k6 run capstone1/scripts/payment_20k.js \
  --out json=capstone1/results/payment_benchmark.json
```

**Results Template:**

```
═══════════════════════════════════════════════════════════
  Capstone 1 — Financial Ledger Benchmark Results
═══════════════════════════════════════════════════════════
Date:         Aug 01, 2025
Stack:        Patroni HA + 5-broker Kafka + Debezium

WRITE PERFORMANCE (k6 → PaymentSvc → PostgreSQL):
  Peak TPS:          ___  (target: 20,000)
  p50 latency:       ___ ms  (target: < 5ms)
  p99 latency:       ___ ms  (target: < 40ms)
  Error rate:        ___% (target: < 0.1%)

READ PERFORMANCE (k6 → AccountSvc → PG replica):
  Peak QPS:          ___  (target: 80,000)
  p50 latency:       ___ ms  (target: < 5ms)
  p99 latency:       ___ ms  (target: < 50ms)

KAFKA METRICS:
  Fraud alert latency: ___ ms  (target: < 500ms)
  Consumer lag peak:   ___  (target: < 1s)

CHAOS RESULTS:
  Patroni failover time:  ___s  (target: < 30s)
  Data loss on failover:  ___ bytes  (target: 0)
  Double-spend attempts:  50 rejected / 50 approved ✅
  Duplicate idempotency:  0 double-debits ✅
═══════════════════════════════════════════════════════════
```

---

## 10. ADRs

### ADR-001: Optimistic Locking over SELECT FOR UPDATE

```markdown
## Decision: Use version-column optimistic locking for balance updates

## Context
Balance updates require serialization to prevent double-spend.
Options: SELECT FOR UPDATE (pessimistic), version column (optimistic).

## Decision
Version column (Hibernate @Version). On conflict:
OptimisticLockingFailureException → @Retryable with backoff.

## Rationale
SELECT FOR UPDATE holds locks for full transaction duration.
At 20K TPS, lock contention on the same account_id would queue
transactions, adding queueing latency. Optimistic locking assumes
low contention per account (correct: most accounts have 1-2
concurrent requests). Retry cost for contention cases (< 1%)
is far less than the median locking overhead.

## Consequences
+ Higher throughput: no locks held, no queueing
+ Compatible with read replicas (reads don't need locks)
- Requires retry logic: @Retryable with backoff
- Cannot prevent multiple concurrent debits from seeing $50
  simultaneously — resolved by CHECK constraint (balance >= 0)
```

---

## 11. Deliverables Checklist

- [ ] `EXPLAIN BUFFERS` output for balance lookup — partition pruning confirmed
- [ ] Concurrent double-spend test: exactly 50 succeed on $50 balance
- [ ] Duplicate idempotency_key: zero double-debits verified
- [ ] Patroni failover: < 30s, 0 data loss (LSN comparison)
- [ ] pgbench output: 20K TPS sustained 5 minutes
- [ ] k6 report: p99 < 40ms at 20K TPS
- [ ] Fraud alert Grafana screenshot: latency < 500ms
- [ ] Jaeger trace: HTTP → Kafka → DB span visible
- [ ] Replication slot lag: < 500MB during peak load
- [ ] ADR-001 (optimistic locking), ADR-002 (outbox vs direct Kafka)
- [ ] CAP/PACELC analysis document

---

## 12. Further Reading

- DDIA Ch.7 pp.242–246 — Preventing lost updates (optimistic locking)
- DDIA Ch.6 pp.205–208 — Partitioning secondary indexes
- "Optimistic Locking in JPA" — Vlad Mihalcea (vladmihalcea.com)
- "The Transactional Outbox Pattern" — Gunnar Morling (morling.dev)
- PostgreSQL documentation: Partitioning, MVCC, autovacuum

---
---

# Capstone 2 — Real-Time Ride-Sharing Platform

> **Weeks 11–12 | Aug 2–9 | Target: 15K location updates/sec / ride match < 2s p95**

---

## Table of Contents

1. [Why This Is Hard](#c2-1-why-this-is-hard)
2. [Architecture Design](#c2-2-architecture-design)
3. [C4 Diagrams](#c2-3-c4-diagrams)
4. [Data Model](#c2-4-data-model)
5. [Infra Setup](#c2-5-infra-setup)
6. [Implementation Guide](#c2-6-implementation-guide)
7. [Surge Pricing Stream](#c2-7-surge-pricing-stream)
8. [Chaos Engineering](#c2-8-chaos-engineering)
9. [Benchmark Targets](#c2-9-benchmark-targets)
10. [Key Tradeoffs](#c2-10-key-tradeoffs)
11. [Deliverables Checklist](#c2-11-deliverables-checklist)

---

## C2-1. Why This Is Hard

```
┌──────────────────────────────────────────────────────────────────┐
│              Ride-Sharing — Core Challenges                      │
│                                                                  │
│  CHALLENGE 1: 15K location updates/sec with < 50ms query        │
│  10,000 drivers sending GPS every 3 seconds                     │
│  → Redis GEOADD/GEORADIUS: O(N log N) geospatial index          │
│  → Key per driver with TTL (remove offline drivers)             │
│                                                                  │
│  CHALLENGE 2: Ride matching < 2s p95                            │
│  Rider requests → find nearest available driver in 5km          │
│  → GlobalKTable: latest driver state on all Streams tasks        │
│  → KStream-GlobalKTable join: foreign-key by geo-proximity      │
│                                                                  │
│  CHALLENGE 3: Hot partition (all Chennai drivers → partition 7) │
│  Driver IDs cluster by city → one partition overwhelmed         │
│  → Salted key: driver_id + "_" + (update_count % 4)            │
│  → Merge in Streams before GlobalKTable update                  │
│                                                                  │
│  CHALLENGE 4: Surge pricing recalculation < 5s                  │
│  Demand spike in a geo-area → multiply fares                    │
│  → Session windows per geo-hash prefix                          │
│  → Output surge multiplier events to driver app                 │
│                                                                  │
│  CHALLENGE 5: WebSocket connections (50K concurrent)            │
│  Driver app + rider app need push updates                       │
│  → Spring WebSocket + Nginx sticky sessions                     │
│  → Redis pub/sub as backplane (multiple WS server nodes)        │
└──────────────────────────────────────────────────────────────────┘
```

---

## C2-2. Architecture Design

```
┌──────────────────────────────────────────────────────────────────┐
│              Ride-Sharing Platform — Full Architecture           │
│                                                                  │
│  Mobile apps (Driver + Rider)                                    │
│  └── WebSocket (sticky, Nginx) → WS Gateway :8090               │
│                                                                  │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐          │
│  │LocationSvc  │    │MatchingSvc  │    │RideStateSvc │          │
│  │Redis GEOADD │    │KStream join │    │Saga manager │          │
│  │Kafka produce│    │GlobalKTable │    │4-step saga  │          │
│  └──────┬──────┘    └──────┬──────┘    └──────┬──────┘          │
│         │                 │                   │                  │
│  Kafka: location-events   ride-requests   ride-events           │
│  (48 partitions)                                                 │
│         │                                                        │
│  ┌──────▼──────────────────────────────────────────────────┐    │
│  │  Kafka Streams                                          │    │
│  │  ├── GlobalKTable: latest driver location              │    │
│  │  ├── KStream ⋈ GlobalKTable: ride ↔ driver match      │    │
│  │  └── Session window surge pricing per geo-hash         │    │
│  └──────┬──────────────────────────────────────────────────┘    │
│         │                                                        │
│  ┌──────▼──────────┐   ┌──────────────────────────────────┐     │
│  │ PostgreSQL HA   │   │  Redis 7 (geospatial + pub/sub)  │     │
│  │ rides history   │   │  driver:online sorted set        │     │
│  │ PostGIS GIST    │   │  TTL=30s per driver              │     │
│  └──────┬──────────┘   └──────────────────────────────────┘     │
│         │                                                        │
│  ┌──────▼──────────┐                                             │
│  │ ClickHouse      │  1B row ride analytics                      │
│  │ MergeTree,      │  "top 10 routes last 30 days" < 3s          │
│  │ ORDER BY city   │                                             │
│  └─────────────────┘                                             │
└──────────────────────────────────────────────────────────────────┘
```

---

## C2-3. C4 Diagrams

### System Context

```
┌──────────────────────────────────────────────────────────────────┐
│  [Context] Ride-Sharing Platform                                 │
│                                                                  │
│  ┌────────┐                                                      │
│  │ Driver │──GPS updates──▶┌──────────────────────────────┐     │
│  │ (App)  │                │  Ride-Sharing Platform       │     │
│  └────────┘ ◀──match/surge─│  Real-time matching,         │     │
│                             │  surge pricing, analytics   │     │
│  ┌────────┐ ──ride request─▶│                              │     │
│  │ Rider  │ ◀──driver ETA──┘──────────────────────────────┘     │
│  │ (App)  │                          │                           │
│  └────────┘              ┌───────────▼──────────────┐           │
│                           │  Payment Gateway (ext)   │           │
│                           │  Stripe / Razorpay       │           │
│                           └──────────────────────────┘           │
└──────────────────────────────────────────────────────────────────┘
```

---

## C2-4. Data Model

```sql
-- Redis: driver real-time location (geospatial)
-- GEOADD drivers:online <lon> <lat> <driver_id>
-- GEORADIUS drivers:online <lon> <lat> 5 km ASC COUNT 10 WITHCOORD WITHDIST
-- EXPIRE drivers:online:<driver_id> 30

-- PostgreSQL: rides history (PostGIS, partitioned monthly)
CREATE EXTENSION postgis;

CREATE TABLE rides (
    ride_id         UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    driver_id       UUID         NOT NULL,
    rider_id        UUID         NOT NULL,
    pickup_location GEOGRAPHY(POINT, 4326) NOT NULL,
    dropoff_location GEOGRAPHY(POINT, 4326),
    surge_multiplier NUMERIC(4,2) NOT NULL DEFAULT 1.0,
    status          VARCHAR(30)  NOT NULL DEFAULT 'REQUESTED',
    fare_amount     NUMERIC(10,2),
    started_at      TIMESTAMPTZ,
    ended_at        TIMESTAMPTZ,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
) PARTITION BY RANGE (created_at);

-- Monthly partitions
CREATE TABLE rides_2025_08 PARTITION OF rides
    FOR VALUES FROM ('2025-08-01') TO ('2025-09-01');

-- GIST index for geospatial queries
CREATE INDEX rides_pickup_gist
    ON rides USING GIST (pickup_location);

-- Nearest rides query:
SELECT ride_id,
       ST_Distance(pickup_location,
           ST_MakePoint(80.27, 13.08)::GEOGRAPHY) AS distance_m
FROM rides
WHERE ST_DWithin(pickup_location,
    ST_MakePoint(80.27, 13.08)::GEOGRAPHY, 5000)  -- within 5km
  AND status = 'COMPLETED'
  AND created_at >= now() - INTERVAL '30 days'
ORDER BY distance_m
LIMIT 20;
```

---

## C2-5. Infra Setup

```yaml
# Additional services for Capstone 2
# (extend Capstone 1 compose or create separate)

redis:
  image: redis:7-alpine
  container_name: c2-redis
  networks: [ride-net]
  command: >
    redis-server
    --maxmemory 4gb
    --maxmemory-policy allkeys-lru
    --save ""
  ports: ["6379:6379"]
  deploy: { resources: { limits: { memory: 4G } } }

clickhouse:
  image: clickhouse/clickhouse-server:24
  container_name: c2-clickhouse
  networks: [ride-net]
  environment:
    CLICKHOUSE_DB: rides
    CLICKHOUSE_USER: ddia
    CLICKHOUSE_PASSWORD: ddia_secret
  volumes: [clickhouse_data:/var/lib/clickhouse]
  ports: ["8123:8123","9000:9000"]
  deploy: { resources: { limits: { memory: 6G } } }
```

---

## C2-6. Implementation Guide

### Location Service

```java
@Service
public class LocationService {

    private final StringRedisTemplate redis;
    private final KafkaTemplate<String, LocationEvent> kafka;

    public void updateDriverLocation(String driverId,
                                      double longitude,
                                      double latitude) {
        // 1. Update Redis geospatial index (< 1ms)
        redis.opsForGeo().add(
            "drivers:online",
            new RedisGeoCommands.GeoLocation<>(
                driverId,
                new Point(longitude, latitude)
            )
        );

        // 2. Set TTL for offline detection (30s)
        redis.expire("drivers:online:" + driverId, Duration.ofSeconds(30));

        // 3. Publish to Kafka for Streams GlobalKTable
        // Salted key to avoid hot partition (Chennai drivers → partition 7)
        String saltedKey = driverId + "_" + (updateCounter.incrementAndGet() % 4);
        kafka.send("driver-locations", saltedKey,
            LocationEvent.builder()
                .driverId(driverId)
                .longitude(longitude)
                .latitude(latitude)
                .timestamp(Instant.now())
                .build()
        );
    }

    public List<NearbyDriver> findNearbyDrivers(double longitude,
                                                  double latitude,
                                                  double radiusKm) {
        // O(N log N) Redis GEORADIUS — target < 50ms
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> results =
            redis.opsForGeo().radius(
                "drivers:online",
                new Circle(new Point(longitude, latitude),
                           new Distance(radiusKm, RedisGeoCommands.DistanceUnit.KILOMETERS)),
                RedisGeoCommands.GeoRadiusCommandArgs.newGeoRadiusArgs()
                    .includeDistance()
                    .includeCoordinates()
                    .sortAscending()
                    .limit(10)
            ).getContent();

        return results.stream()
            .map(r -> NearbyDriver.builder()
                .driverId(r.getContent().getName())
                .distanceKm(r.getDistance().getValue())
                .longitude(r.getContent().getPoint().getX())
                .latitude(r.getContent().getPoint().getY())
                .build())
            .toList();
    }
}
```

### Ride Matching Streams

```java
@Configuration
public class RideMatchingTopology {

    @Bean
    public KafkaStreams matchingStreams() {
        StreamsBuilder builder = new StreamsBuilder();

        // GlobalKTable: latest position for ALL drivers (replicated everywhere)
        GlobalKTable<String, DriverLocation> drivers = builder.globalTable(
            "driver-locations",
            Consumed.with(Serdes.String(), driverSerde),
            Materialized.<String, DriverLocation, KeyValueStore<Bytes, byte[]>>
                as("driver-location-store")
        );

        KStream<String, RideRequest> requests =
            builder.stream("ride-requests",
                Consumed.with(Serdes.String(), requestSerde));

        // Foreign-key join: find nearest driver for each ride request
        requests.join(
            drivers,
            (riderId, request) -> {
                // Find nearest driver key from Redis
                List<NearbyDriver> nearby = locationService
                    .findNearbyDrivers(request.getLon(), request.getLat(), 5.0);
                return nearby.isEmpty() ? null : nearby.get(0).getDriverId();
            },
            (request, driver) -> RideMatch.builder()
                .rideId(UUID.randomUUID())
                .request(request)
                .driver(driver)
                .estimatedPickupSecs(
                    (long)(driver.getDistanceKm() / 0.5 * 60))
                .build()
        )
        .filter((k, v) -> v != null)
        .to("ride-matches");

        Properties props = new Properties();
        props.put(APPLICATION_ID_CONFIG, "ride-matching-v1");
        props.put(BOOTSTRAP_SERVERS_CONFIG,
            "kafka-1:9092,kafka-2:9092,kafka-3:9092");
        props.put(PROCESSING_GUARANTEE_CONFIG, EXACTLY_ONCE_V2);

        return new KafkaStreams(builder.build(), props);
    }
}
```

---

## C2-7. Surge Pricing Stream

```java
// Session window surge pricing per geo-hash area
KStream<String, RideRequest> requests =
    builder.stream("ride-requests");

requests
    .selectKey((k, v) -> v.getGeoHashPrefix(5))  // ~5km grid cell
    .groupByKey()
    .windowedBy(
        SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(5))
    )
    .count(Materialized.as("surge-demand-store"))
    .toStream()
    .filter((wk, count) -> count > 50)
    .mapValues(count -> {
        double multiplier;
        if      (count > 200) multiplier = 2.5;
        else if (count > 100) multiplier = 2.0;
        else                  multiplier = 1.5;
        return SurgeEvent.builder()
            .geoHash(wk.key())
            .multiplier(multiplier)
            .demandCount(count)
            .build();
    })
    .to("surge-pricing-events");
```

---

## C2-8. Chaos Engineering

```bash
# CHAOS 1: Redis restart mid-ride
docker stop c2-redis
sleep 10
docker start c2-redis
# Verify: active rides survive Redis restart (state in PostgreSQL)
# Driver locations rebuild from Kafka GlobalKTable on reconnect

# CHAOS 2: Kafka Streams crash mid-join
docker stop streams-app
# State store on disk; RocksDB restores from changelog topic on restart
docker start streams-app
# Measure: state restoration time, missed ride matches during gap

# CHAOS 3: Demand spike simulation (surge test)
seq 1 500 | xargs -P 500 -I{} curl -s -X POST \
  http://localhost:8080/api/rides/request \
  -d '{"rider_id":"rider-{}","pickup":{"lon":80.27,"lat":13.08}}'
# Verify: surge multiplier activates for geo-hash within 5s
curl http://localhost:8080/api/surge?geo_hash=tbbd

# CHAOS 4: Hot partition check
docker exec -it kafka-1 kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe --group ride-matching-v1 | \
  awk '{print $3, $6}' | sort -k2 -nr | head -10
# Verify: no single partition has > 3× average lag
```

---

## C2-9. Benchmark Targets

```
═══════════════════════════════════════════════════════════
  Capstone 2 — Ride-Sharing Benchmark Results
═══════════════════════════════════════════════════════════
Location updates/sec:    ___  (target: 15,000)
Redis GEORADIUS p99:     ___ ms  (target: < 50ms)
Ride match latency p95:  ___s   (target: < 2s)
Surge pricing recalc:    ___s   (target: < 5s)
WebSocket connections:   ___    (target: 50,000)
ClickHouse 1B row query: ___s   (target: < 3s)
Streams state recovery:  ___s   (target: < 30s after crash)
═══════════════════════════════════════════════════════════
```

---

## C2-10. Key Tradeoffs

**Redis geospatial vs PostgreSQL PostGIS for real-time location.** Redis GEOADD/GEORADIUS is O(N log N), in-memory, sub-millisecond. PostGIS GIST index is disk-backed, suitable for historical queries. Real-time location must use Redis. Historical analytics (which routes are most popular?) use PostGIS on rides table. Both are correct for their respective use case.

**GlobalKTable vs KTable for driver location.** With KTable (partitioned), a ride request on task 0 can only match drivers in task 0's partition. Driver assignment would be unfair and incomplete. GlobalKTable replicates all driver state to every task. With 10,000 drivers × 50 bytes per location = 500KB — trivial to replicate globally.

**Session windows for surge vs tumbling windows.** Tumbling windows compute demand in fixed 5-minute blocks — surge resets every 5 minutes regardless of ongoing demand. Session windows close only when demand drops (inactivity gap). This matches Uber's actual surge behaviour: surge persists as long as demand stays high.

---

## C2-11. Deliverables Checklist

- [ ] Redis GEORADIUS query < 50ms under 15K updates/sec load
- [ ] Ride match latency p95 < 2s (k6 measurement)
- [ ] Surge pricing activates within 5s of demand spike
- [ ] Hot partition check: max partition lag < 3× average
- [ ] PostGIS ST_DWithin EXPLAIN output (GIST index used)
- [ ] ClickHouse query on 1B rows < 3s (benchmark screenshot)
- [ ] Streams state recovery < 30s after crash
- [ ] WebSocket connection count: 50K sustained
- [ ] ADR: Redis vs PostGIS for real-time location
- [ ] ADR: GlobalKTable vs KTable for driver matching
