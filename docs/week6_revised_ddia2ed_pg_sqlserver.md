# Week 6 — Transactions, Distributed Txns & Exactly-Once Messaging

> **Phase 2 | Dates: Jun 22–26 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.8 — ACID, Isolation Levels, 2PC, Saga, Exactly-Once Message Processing**
> **Engines: PostgreSQL 16 SSI (Mon–Thu) · SQL Server MS DTC + Retry Patterns (Friday)**
> **Target: Write skew proof · Serializable SSI demo · Exactly-once Kafka outbox pattern**

---

## C4 Architecture Diagrams
> 📄 **Colorful PDF:** `week6_c4_diagrams.pdf`

---

### Diagram 1 — ACID in Practice

```
  DDIA Ch.8 p.278 — The Meaning of ACID

  A — Atomicity: WAL ensures all-or-nothing. NOT about concurrency (that is Isolation).
      If error mid-txn → ROLLBACK → state as if transaction never ran.
      Post Office Horizon: missing ACID → workers wrongly prosecuted for DB bugs.

  C — Consistency: Application invariants + DB constraints.
      DB enforces: CHECK, FOREIGN KEY, UNIQUE.
      App must enforce: "total credits always = total debits across ledger".
      DDIA: "The C in ACID is a bit of a misnomer — it depends on the application."

  I — Isolation: Concurrent transactions don't see each other's partial state.
      PostgreSQL: SSI (non-blocking predicate locks).
      SQL Server: SERIALIZABLE via 2PL (blocking range locks).

  D — Durability: WAL fsync before COMMIT ACK. synchronous_commit=on.
      Sync replica = second durable copy (Patroni from Week 4).
```

---

### Diagram 2 — Isolation Levels + Anomalies Matrix

```
  ┌──────────────────────────┬────────────┬────────────┬──────────┬────────────┐
  │  Isolation Level         │ Dirty Read │ Non-Repeat │ Phantom  │ Write Skew │
  ├──────────────────────────┼────────────┼────────────┼──────────┼────────────┤
  │  READ UNCOMMITTED        │ Possible   │ Possible   │ Possible │ Possible   │
  │  READ COMMITTED (default)│ Prevented  │ Possible   │ Possible │ Possible   │
  │  REPEATABLE READ         │ Prevented  │ Prevented  │ Possible │ Possible   │
  │  SERIALIZABLE (SSI) ✅   │ Prevented  │ Prevented  │Prevented │ Prevented  │
  └──────────────────────────┴────────────┴────────────┴──────────┴────────────┘

  Write Skew — The Subtlest Anomaly (DDIA Ch.8 p.304):
  Doctor on-call: at least 1 doctor must always be on call.
  Txn A (Alice): SELECT count(*) WHERE on_call → 2 → removes self
  Txn B (Bob):   SELECT count(*) WHERE on_call → 2 → removes self
  Both commit → 0 doctors on call ❌ (invariant violated!)
  Both read valid data; both made individually correct decisions.
  Combined effect violates invariant. READ COMMITTED cannot see it.

  Fix 1: SERIALIZABLE (SSI detects anti-dependency cycle → aborts one txn) ✅
  Fix 2: SELECT FOR UPDATE on the count → pessimistic lock
  Fix 3: pg_advisory_xact_lock() → application-level mutex

  Capstone 1: balance check + debit = same write skew candidate!
  Solution chosen: optimistic locking (version column + @Retryable) ✅
```

---

### Diagram 3 — 2PC Failure Modes vs Saga

```
  DDIA Ch.8 pp.319-328

  2PC Coordinator Crash (the fundamental problem):
  Phase 1 — Prepare:
    Coordinator → A: "Prepare?" → A: "Ready ✅"
    Coordinator → B: "Prepare?" → B: "Ready ✅"
  Phase 2 — Commit:
    Coordinator → A: "Commit" → A commits
    *** COORDINATOR CRASHES ***
    B: holds locks INDEFINITELY, cannot commit or abort ❌
    System blocked until coordinator recovers (minutes to hours!)

  ┌──────────────────────┬──────────────────────────┬──────────────────────┐
  │  Property            │  2PC                     │  Saga ✅ (chosen)    │
  ├──────────────────────┼──────────────────────────┼──────────────────────┤
  │  ACID guarantee      │  Full atomicity           │  ACD only (no Isol.) │
  │  Coordinator crash   │  Blocks ALL participants  │  Saga state persists │
  │  Cross-HTTP services │  Not practical            │  Natural fit ✅       │
  │  Latency             │  High (2 RTT + locks)     │  Lower (async)       │
  │  Compensation        │  Automatic rollback       │  Manual callbacks    │
  │  Capstone 3          │  ❌ Avoid                 │  ✅ 7-step saga       │
  └──────────────────────┴──────────────────────────┴──────────────────────┘

  DDIA Ch.8 p.328: "The problem with distributed transactions is that they
  tend to be poorly implemented in practice... an XA transaction coordinator
  is often a simple library, without any built-in fault tolerance."
```

---

### Diagram 4 — Exactly-Once Message Processing (NEW in DDIA 2nd Ed)

```
  Delivery guarantees:
  At-most-once:  send and forget → may be lost
  At-least-once: retry on failure → may be duplicate ← most common
  Exactly-once:  idempotent + dedup → processed exactly once ✅

  Kafka Exactly-Once Producer (enable.idempotence=true):
  Producer sends msg with sequence number per partition.
  Broker tracks last sequence per producer_id.
  Retry after crash: same sequence → broker discards duplicate ✅

  Transactional Outbox + Debezium (Capstone pattern):
  BEGIN;
    UPDATE accounts SET balance = balance - 100 WHERE id = 42;
    INSERT INTO outbox_events (event_type, payload, idempotency_key)
           VALUES ('PaymentDebited', '{"amount":100}', 'pay-uuid-001');
  COMMIT; ← BOTH writes atomic ✅

  Debezium reads outbox_events via WAL → publishes to Kafka.
  Consumer: INSERT INTO processed_events ON CONFLICT DO NOTHING
  → idempotent: duplicate = already in processed_events → skip ✅
  Result: exactly-once end-to-end (PG + Kafka + Consumer DB)
```

---

### Diagram 5 — PostgreSQL vs SQL Server Week 6

```
  ┌──────────────────────────┬────────────────────────┬───────────────────────┐
  │  Concept                 │  PostgreSQL 16          │  SQL Server 2022      │
  ├──────────────────────────┼────────────────────────┼───────────────────────┤
  │  Default isolation       │  READ COMMITTED (MVCC)  │  READ COMMITTED (lock)│
  │  Serializable impl.      │  SSI (non-blocking)     │  2PL (blocking) ❌    │
  │  Write skew fix          │  SERIALIZABLE SSI ✅    │  SERIALIZABLE 2PL     │
  │  Distributed txn         │  dblink + pg_trgm       │  MS DTC (MSDTC)       │
  │  Retry pattern           │  @Retryable Spring      │  TRY/CATCH + WAITFOR  │
  │  Exactly-once outbox     │  outbox + Debezium WAL  │  outbox + SQL CDC     │
  │  Idempotency dedup       │  ON CONFLICT DO NOTHING │  Same pattern ✅       │
  │  Advisory locks          │  pg_advisory_xact_lock  │  sp_getapplock        │
  │  Deadlock monitor        │  log_lock_waits=on      │  sys.dm_exec_requests │
  │  Savepoints              │  SAVEPOINT standard     │  SAVE TRANSACTION     │
  │  Week 6 SQL coverage     │  100%                   │  ~85% ✅              │
  │  Key gap                 │  SSI non-blocking       │  2PL blocks under load│
  └──────────────────────────┴────────────────────────┴───────────────────────┘
```

---

## Table of Contents
1. [Weekly Schedule](#1-weekly-schedule)
2. [Monday — ACID + Isolation Levels (30m+30m)](#2-monday)
3. [Tuesday — Write Skew + SSI Lab (30m+30m)](#3-tuesday)
4. [Wednesday — 2PC + Exactly-Once (30m+30m)](#4-wednesday)
5. [Thursday — Full Lab: 100 Concurrent Debits (60m)](#5-thursday)
6. [Friday — SQL Server Distributed Transactions (60m)](#6-friday)
7. [Key Tradeoffs](#7-key-tradeoffs)
8. [Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬───────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                      │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Monday  │  30m + 30m     │  ACID theory · isolation levels comparison    │
│          │                │  Lab: observe non-repeatable read live        │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Tuesday │  30m + 30m     │  Write skew demo · SSI vs SELECT FOR UPDATE   │
│          │                │  Lab: doctor on-call write skew + SSI fix     │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Wednesday│ 30m + 30m     │  2PC failure modes · exactly-once messaging   │
│           │               │  Lab: transactional outbox + idempotency key  │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Thursday│  60m lab       │  100 concurrent -$1 on $50 balance            │
│          │                │  Exactly 50 succeed proof · Kafka txn producer│
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Friday  │  60m SQL Server│  MS DTC · TRY/CATCH retry · deadlock trace    │
│          │                │  Transactional outbox pattern (SQL Server)    │
└──────────┴────────────────┴───────────────────────────────────────────────┘
```

---

## 2. Monday — ACID + Isolation Levels

### Theory (30 min)

DDIA Ch.8 opens with the Post Office Horizon scandal — a real case where non-ACID accounting software caused records to vanish or duplicate, leading to 900+ UK postal workers prosecuted for false accounting. The engineering lesson: ACID guarantees are not theoretical — they are the contract between your system and your users that says "your balance is correct."

Key re-framing: **Atomicity is not about concurrency.** In multithreading, "atomic" means no other thread sees a half-finished state. In ACID, it means: if a transaction cannot complete, ALL its writes are discarded. Concurrency is handled by **Isolation** — the I in ACID.

### Lab (30 min) — Observe Isolation Anomalies

```sql
-- ① Setup
CREATE TABLE IF NOT EXISTS lab.bank_demo (
    id      INT PRIMARY KEY,
    balance NUMERIC(12,2) NOT NULL
);
TRUNCATE lab.bank_demo;
INSERT INTO lab.bank_demo VALUES (1, 1000.00), (2, 500.00);

-- ② READ COMMITTED: non-repeatable read anomaly
-- Terminal A:
BEGIN; -- READ COMMITTED (default)
SELECT balance FROM lab.bank_demo WHERE id = 1; -- sees 1000.00

-- Terminal B (while A is open):
UPDATE lab.bank_demo SET balance = 200.00 WHERE id = 1; COMMIT;

-- Terminal A continues:
SELECT balance FROM lab.bank_demo WHERE id = 1; -- now sees 200.00 ← different!
COMMIT;
-- Same transaction, different result = non-repeatable read anomaly

-- ③ REPEATABLE READ: snapshot prevents this
-- Terminal A:
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT balance FROM lab.bank_demo WHERE id = 1; -- sees 200.00

-- Terminal B: UPDATE bank_demo SET balance = 999.00 WHERE id = 1; COMMIT;

-- Terminal A:
SELECT balance FROM lab.bank_demo WHERE id = 1; -- still sees 200.00 ✅
COMMIT; -- snapshot from BEGIN is preserved throughout transaction

-- ④ Check current isolation level
SHOW transaction_isolation;
```

---

## 3. Tuesday — Write Skew + SSI

### Theory (30 min)

Write skew (DDIA Ch.8 p.304) is the hardest isolation anomaly because both transactions individually make a correct decision, but the combined result violates a cross-row invariant. Locking a single row does not help — the invariant spans multiple rows. PostgreSQL SSI uses **predicate locking**: it tracks which rows and ranges each transaction read, and if two transactions create a read/write dependency cycle, SSI aborts one.

### Lab (30 min)

```sql
-- Doctor on-call setup
CREATE TABLE IF NOT EXISTS lab.doctor_oncall (
    doctor_id INT PRIMARY KEY,
    name      VARCHAR(100) NOT NULL,
    on_call   BOOLEAN NOT NULL DEFAULT true
);
TRUNCATE lab.doctor_oncall;
INSERT INTO lab.doctor_oncall VALUES (1,'Alice',true),(2,'Bob',true);

-- ① DEMONSTRATE WRITE SKEW (READ COMMITTED cannot prevent)
-- Run simultaneously in two terminals:
-- Terminal A:
BEGIN;
DO $$ DECLARE cnt INT; BEGIN
  SELECT count(*) INTO cnt FROM lab.doctor_oncall WHERE on_call;
  IF cnt >= 2 THEN UPDATE lab.doctor_oncall SET on_call=false WHERE doctor_id=1; END IF;
END $$;
COMMIT;

-- Terminal B (concurrent):
BEGIN;
DO $$ DECLARE cnt INT; BEGIN
  SELECT count(*) INTO cnt FROM lab.doctor_oncall WHERE on_call;
  IF cnt >= 2 THEN UPDATE lab.doctor_oncall SET on_call=false WHERE doctor_id=2; END IF;
END $$;
COMMIT;

SELECT * FROM lab.doctor_oncall; -- 0 on-call doctors ❌

-- ② FIX: SERIALIZABLE SSI
TRUNCATE lab.doctor_oncall;
INSERT INTO lab.doctor_oncall VALUES (1,'Alice',true),(2,'Bob',true);

-- Both terminals run with SERIALIZABLE:
BEGIN ISOLATION LEVEL SERIALIZABLE;
DO $$ DECLARE cnt INT; BEGIN
  SELECT count(*) INTO cnt FROM lab.doctor_oncall WHERE on_call;
  IF cnt >= 2 THEN UPDATE lab.doctor_oncall SET on_call=false WHERE doctor_id=1; END IF;
END $$;
COMMIT;
-- One commits, other gets: ERROR: could not serialize access
-- Retry: sees count=1 → does NOT go off-call ✅

-- ③ Optimistic locking (Capstone 1 pattern - no locks held)
-- 100 concurrent clients, balance=$50, each tries debit $1
-- Exactly 50 should succeed
UPDATE lab.accounts_sharded
SET balance = balance - 1,
    version = version + 1
WHERE account_id = 1
  AND balance   >= 1
  AND version    = :known_version;
-- 0 rows = concurrent modification → @Retryable retries (Spring Boot)
```

---

## 4. Wednesday — 2PC + Exactly-Once

### Lab (30 min) — Transactional Outbox

```sql
-- Outbox tables
CREATE TABLE IF NOT EXISTS lab.outbox_events (
    event_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50)  NOT NULL,
    aggregate_id    BIGINT       NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         JSONB        NOT NULL,
    idempotency_key UUID         NOT NULL UNIQUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    dispatched      BOOLEAN      NOT NULL DEFAULT false
);

CREATE TABLE IF NOT EXISTS lab.processed_events (
    event_id        UUID         PRIMARY KEY,
    processor_group VARCHAR(100) NOT NULL,
    processed_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- Atomic business + outbox (same transaction)
BEGIN;
  UPDATE lab.accounts_sharded
  SET balance=balance-100, version=version+1
  WHERE account_id=42 AND balance>=100;

  INSERT INTO lab.outbox_events
    (aggregate_type, aggregate_id, event_type, payload, idempotency_key)
  VALUES
    ('Account', 42, 'PaymentDebited',
     '{"amount":100,"currency":"INR"}',
     'a1b2c3d4-0000-0000-0000-000000000001');
COMMIT; -- Both committed atomically ✅

-- Consumer idempotency function
CREATE OR REPLACE FUNCTION lab.try_process_event(
    p_event_id UUID, p_group VARCHAR(100)
) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO lab.processed_events (event_id, processor_group)
  VALUES (p_event_id, p_group)
  ON CONFLICT (event_id) DO NOTHING;
  RETURN FOUND;
END $$;

-- Test: duplicate delivery (Kafka at-least-once)
SELECT lab.try_process_event(
  'a1b2c3d4-0000-0000-0000-000000000001', 'fraud-detector');
-- Returns: true → process the event

SELECT lab.try_process_event(
  'a1b2c3d4-0000-0000-0000-000000000001', 'fraud-detector');
-- Returns: false → already processed → skip safely ✅
```

---

## 5. Thursday — Full Lab: Concurrent Balance Test

```bash
# Reset: $50 balance, 100 clients each debit $1 → exactly 50 succeed
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "UPDATE lab.accounts_sharded SET balance=50,version=0 WHERE account_id=1;"

cat > /tmp/debit.sql << 'EOF'
UPDATE lab.accounts_sharded
SET balance=balance-1, version=version+1
WHERE account_id=1 AND balance>=1;
EOF

docker exec -it pg-primary pgbench -U ddia -d labdb \
  -c 100 -j 10 -t 1 -r \
  -f /tmp/debit.sql 2>&1 | tee /tmp/debit_result.txt

# Verify exactly 50 debits
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "SELECT balance, version FROM lab.accounts_sharded WHERE account_id=1;"
# Expected: balance=0.000000 version=50 ✅

# Kafka idempotent producer test (Spring Boot config)
# spring.kafka.producer.enable-idempotence=true
# spring.kafka.producer.acks=all
# spring.kafka.producer.retries=2147483647

docker cp pg-primary:/tmp/debit_result.txt \
  C:\ddia-study\week6\results\concurrent_debit_proof.txt
```

---

## 6. Friday — SQL Server Distributed Transactions

```sql
USE ddia_lab; GO

-- ① SERIALIZABLE in SQL Server (2PL — different from PostgreSQL SSI)
BEGIN TRANSACTION;
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;
SELECT count(*) FROM dbo.orders WHERE status = 'PENDING';
-- SQL Server holds a RANGE LOCK on PENDING rows
-- Any INSERT of PENDING rows in another session BLOCKS ← 2PL behaviour
-- PostgreSQL SSI would NOT block — it uses predicate locks instead
COMMIT;

-- ② TRY/CATCH retry pattern (= Spring Boot @Retryable)
DECLARE @retry INT = 0;
WHILE @retry < 3 BEGIN
  BEGIN TRY
    BEGIN TRANSACTION;
      UPDATE dbo.orders SET status='PROCESSING'
      WHERE order_id=1 AND status='PENDING';
      IF @@ROWCOUNT = 0 THROW 50001, 'Not available', 1;
    COMMIT TRANSACTION;
    BREAK;
  END TRY
  BEGIN CATCH
    IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
    SET @retry = @retry + 1;
    IF @retry = 3 THROW;
    WAITFOR DELAY '00:00:00.100'; -- 100ms backoff
  END CATCH
END; GO

-- ③ Deadlock monitoring (= log_lock_waits in PostgreSQL)
SELECT r.session_id, r.blocking_session_id,
       r.wait_type, r.wait_time/1000.0 AS wait_sec,
       LEFT(t.text, 80) AS query
FROM sys.dm_exec_requests r
CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t
WHERE r.blocking_session_id > 0;

-- ④ Transactional outbox (same pattern as PostgreSQL)
BEGIN TRANSACTION;
  UPDATE dbo.orders SET status='COMPLETED' WHERE order_id=1;
  INSERT INTO dbo.outbox_events
    (aggregate_type, aggregate_id, event_type, payload, idempotency_key)
  VALUES ('Order', 1, 'OrderCompleted',
          N'{"order_id":1}', NEWID());
COMMIT; GO

-- ⑤ Advisory locks (= pg_advisory_xact_lock)
BEGIN TRANSACTION;
DECLARE @r INT;
EXEC @r = sp_getapplock
  @Resource='process-payment-42',
  @LockMode='Exclusive',
  @LockOwner='Transaction',
  @LockTimeout=5000;
IF @r >= 0 PRINT 'Lock acquired';
ELSE BEGIN PRINT 'Timeout'; ROLLBACK; END
COMMIT; GO
```

---

## 7. Key Tradeoffs

**SSI (PostgreSQL) vs 2PL (SQL Server SERIALIZABLE) — same guarantee, different performance.** Both prevent write skew. SSI detects read/write dependency cycles and aborts one transaction without holding locks. SQL Server SERIALIZABLE uses range locks — any INSERT into a range you read blocks your transaction. Under 20K TPS, 2PL creates lock convoys and deadlocks; SSI creates occasional aborts that Spring Boot retries. For Capstone 1 financial ledger, SSI is correct.

**2PC is fundamentally unsuitable for microservices.** HTTP services have no shared transaction coordinator. Network partitions during Phase 2 leave participants holding locks indefinitely. Use Saga with idempotent compensating transactions instead — Capstone 3's 7-step saga is the production-correct answer.

**Exactly-once requires three layers working together.** Kafka idempotent producer handles broker-level dedup. Transactional outbox handles PG-to-Kafka atomicity. Consumer dedup table handles at-least-once delivery. Missing any layer = duplicates with real business side effects (double charges, double inventory decrements).

**Optimistic locking scales; pessimistic locking is simpler.** `SELECT FOR UPDATE` holds row locks for the full transaction duration. At 20K TPS on a shared account, this serialises all access. Version column + retry allows all 20K requests to proceed in parallel; only the rare conflict (same account, same millisecond) retries. Choose optimistic for high-throughput OLTP; choose pessimistic for low-frequency critical operations.

---

## 8. Self-Assessment

1. Explain write skew using the doctor on-call example. Why does READ COMMITTED fail to prevent it? Why does REPEATABLE READ also fail? What exactly does SSI detect and abort?

2. A 2PC coordinator crashes after sending "Commit" to Participant A but before Participant B. What state is each participant in? How long is the system blocked?

3. 100 concurrent clients debit $1 from a $50 balance using optimistic locking. Walk through exactly what happens: how many succeed, what does the 51st client receive, how does @Retryable handle it?

4. Explain the transactional outbox pattern end-to-end: the two writes, what reads the outbox, how it reaches Kafka, and how the consumer guarantees idempotency.

5. PostgreSQL SSI uses predicate locks; SQL Server SERIALIZABLE uses range locks (2PL). Under 5000 concurrent reads + writes, which approach creates more contention and why?

---

## 9. Further Reading

| Pages | Topic |
|---|---|
| Ch.8 pp.277–282 | The Meaning of ACID |
| Ch.8 pp.282–316 | Weak isolation levels, write skew |
| Ch.8 pp.316–335 | Serializability, 2PC |
| Ch.8 pp.335–340 | Exactly-Once Message Processing (NEW) |

- [PostgreSQL SSI](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-SERIALIZABLE) — Serializable Snapshot Isolation internals
- [SQL Server Isolation Levels](https://learn.microsoft.com/en-us/sql/t-sql/statements/set-transaction-isolation-level-transact-sql)
- [Kafka Exactly-Once Semantics](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)
- [Transactional Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html) — Chris Richardson

**Next Week Preview:** Week 7 — DDIA Ch.9 Distributed Systems Problems: partial failures, unreliable clocks, Formal Methods + TLA+ (NEW in 2nd ed). Toxiproxy chaos injection, circuit breaker with Resilience4j, SQL Server Always On failure simulation under load.
