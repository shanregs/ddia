# Week 7 — Distributed Systems Problems, Formal Methods & Chaos Engineering

> **Phase 2 | Dates: Jun 29–Jul 3 | 5 Hours Total | 1h/day Mon–Fri**
> **DDIA 2nd Ed: Ch.9 — Partial Failures · Unreliable Clocks · Formal Methods + TLA+ (NEW)**
> **Engines: PostgreSQL 16 + Toxiproxy chaos (Mon–Thu) · SQL Server Always On failure sim (Friday)**
> **Target: Circuit breaker demo · Toxiproxy faults · Metastable failure recovery · TLA+ spec reading**

---

## C4 Architecture Diagrams
> 📄 **Colorful PDF:** `week7_c4_diagrams.pdf`

---

### Diagram 1 — C4 Context: Week 7 Lab System

```
  Week 7 adds Toxiproxy and Resilience4j to the existing Patroni stack.
  All Week 4-6 infrastructure stays running.

  ┌─────────────────────────────────────────────────────────────────────┐
  │  NEW: Toxiproxy :8474 (chaos proxy)                                 │
  │  Sits between Spring Boot and PostgreSQL                            │
  │  Injects: latency · packet loss · connection reset · bandwidth cap  │
  │                                                                     │
  │  NEW: Resilience4j (in Spring Boot)                                 │
  │  Circuit breaker: CLOSED → OPEN → HALF-OPEN state machine          │
  │  Bulkhead: limits concurrent calls to downstream service            │
  │  Retry: exponential backoff + jitter                                │
  │                                                                     │
  │  NEW: Pumba (container chaos)                                       │
  │  Kill processes · simulate network partitions between containers    │
  │  Used for: etcd leader kill, Kafka broker kill, PG replica kill     │
  └─────────────────────────────────────────────────────────────────────┘
```

---

### Diagram 2 — Partial Failures: The Distributed Systems Reality

```
  DDIA Ch.9 p.341 — "Partial Failure"

  Single-machine programs: if something fails, the whole machine fails.
  Distributed systems: some parts fail while others keep running.
  This is fundamental — you cannot assume "it worked or it didn't."

  Reality of network calls:
  ┌────────────────────────────────────────────────────────────────────┐
  │  You send a request — what can happen?                            │
  │                                                                   │
  │  1. Request lost (network packet dropped)                         │
  │  2. Request queued (remote node overloaded, processed later)      │
  │  3. Remote node failed (your request never processed)             │
  │  4. Remote node processed it, response lost on the way back       │
  │  5. Remote node processed it, response delayed by 30 seconds      │
  │  6. Request processed TWICE (retried, both arrived)               │
  │                                                                   │
  │  You CANNOT distinguish these cases from the caller's perspective.│
  │  Timeout just means "no response yet" — not "it failed."          │
  │                                                                   │
  │  Solution: design for idempotency + timeouts + circuit breakers   │
  └────────────────────────────────────────────────────────────────────┘

  Metastable Failure (DDIA Ch.9 p.349 — NEW in 2nd ed):
  ┌────────────────────────────────────────────────────────────────────┐
  │  System overloads → clients retry → MORE load → stuck overloaded  │
  │  Never self-heals — requires intervention (restart, circuit open) │
  │                                                                   │
  │  Example:                                                         │
  │  DB slow → HTTP timeouts → clients retry → DB gets 3× load       │
  │  → DB even slower → more timeouts → more retries → cascade ❌     │
  │                                                                   │
  │  Fix: Exponential backoff + jitter + circuit breaker (open fast!) │
  │  Resilience4j: @CircuitBreaker → OPEN after N failures            │
  │  → callers fail fast (no pile-up) → DB recovers → HALF-OPEN test │
  └────────────────────────────────────────────────────────────────────┘
```

---

### Diagram 3 — Unreliable Clocks (DDIA Ch.9)

```
  DDIA Ch.9 p.355 — "The Problem with Clocks"

  Two types of clocks:
  Time-of-day clock:  returns current wall-clock time (NTP synced)
                      Can JUMP backwards (NTP correction)
                      NEVER use for measuring durations or ordering events!

  Monotonic clock:    always increases, never jumps
                      System.nanoTime() in Java
                      Use for: measuring elapsed time, timeouts

  NTP clock skew between machines: typically 1–50ms, sometimes seconds.

  Last-Write-Wins using wall-clock timestamps:
  ┌────────────────────────────────────────────────────────────────────┐
  │  Node A (clock=T+100ms): writes X=1                               │
  │  Node B (clock=T, ahead): writes X=2 at "same time"              │
  │  LWW: Node A wins (higher timestamp) even though B wrote later!   │
  │  → Silent data loss ❌                                             │
  │                                                                   │
  │  Fix: Logical clocks (Lamport timestamps, vector clocks)          │
  │  Covered in Week 8 (Ch.10 Consensus rewrite)                     │
  └────────────────────────────────────────────────────────────────────┘

  Your Capstone implication:
  NEVER use System.currentTimeMillis() to order events across services.
  Use: event_id BIGSERIAL (monotonic DB sequence) for ordering.
  Or: Kafka partition offset (total order within partition).
  Or: Logical timestamps (Week 8 topic).
```

---

### Diagram 4 — Formal Methods + TLA+ (NEW in DDIA 2nd Ed)

```
  DDIA Ch.9 p.378 — Formal Methods and Randomized Testing

  Why formal methods? (DDIA new section)
  Code review and unit tests find bugs in expected cases.
  Formal specifications find bugs in ALL possible interleavings.

  TLA+ (Temporal Logic of Actions):
  ┌────────────────────────────────────────────────────────────────────┐
  │  Spec: mathematical description of system behaviour               │
  │  Model checker: exhaustively explores all possible states         │
  │  Finds: deadlocks, invariant violations, liveness violations      │
  │                                                                   │
  │  Used by: Amazon (S3, DynamoDB, EC2), Microsoft (Azure storage)   │
  │  "We have found subtle bugs that we would not have found otherwise"│
  │   — Amazon Engineers, 2014 TLA+ paper                             │
  │                                                                   │
  │  Simple Raft leader election spec (pseudocode):                   │
  │  Init: each node state = Follower, term = 0                       │
  │  Action RequestVote: if candidate → send RequestVote to quorum   │
  │  Action BecomeLeader: if votes >= quorum → state = Leader        │
  │  Invariant: AtMostOneLeaderPerTerm                                │
  │  Liveness: EventuallyLeaderElected                               │
  └────────────────────────────────────────────────────────────────────┘

  Randomized Testing (DDIA Ch.9 p.381):
  Jepsen: injects network partitions + kills during real workloads
  Checks: linearizability violations (operations appear out of order)
  Found bugs in: Cassandra, MongoDB, Redis, etcd, CockroachDB
  Your study: run Toxiproxy while checking ledger balance invariants
```

---

### Diagram 5 — Circuit Breaker State Machine

```
  Resilience4j Circuit Breaker States:

  ┌──────────────────────────────────────────────────────────────────────┐
  │                                                                      │
  │   CLOSED ──────── N failures in window ────────▶ OPEN              │
  │   (normal)        (e.g., 5 of last 10)           (fail fast)        │
  │      ▲                                               │               │
  │      │                                         wait timeout          │
  │      │                                         (e.g., 30s)          │
  │      │                                               │               │
  │   success ◀──── 1 success ◀──── HALF-OPEN ◀─────────┘               │
  │                                  (test probe)                        │
  │                      failure ────▶ OPEN (again)                     │
  │                                                                      │
  └──────────────────────────────────────────────────────────────────────┘

  CLOSED:    all calls pass through, count failures
  OPEN:      all calls fail immediately (no DB hit) → fast failure
             Callers get fallback response or exception
             DB gets breathing room to recover
  HALF-OPEN: allow 1 call through as probe
             Success → CLOSED (DB recovered)
             Failure → OPEN (DB still struggling)

  Spring Boot configuration:
  resilience4j.circuitbreaker.instances.postgres-cb:
    slidingWindowSize: 10
    failureRateThreshold: 50         # 50% failure rate → OPEN
    waitDurationInOpenState: 30s     # wait 30s before HALF-OPEN probe
    permittedNumberOfCallsInHalfOpenState: 1

  @CircuitBreaker(name = "postgres-cb", fallbackMethod = "fallback")
  public Account getAccount(long id) { ... }
```

---

### Diagram 6 — PostgreSQL vs SQL Server Week 7

```
  ┌────────────────────────────┬───────────────────────┬─────────────────────┐
  │  Concept                   │  PostgreSQL + Patroni  │  SQL Server AG      │
  ├────────────────────────────┼───────────────────────┼─────────────────────┤
  │  Chaos injection           │  Toxiproxy :8474       │  Resource Governor  │
  │  Network partition sim     │  Toxiproxy latency     │  Firewall rules     │
  │  Container kill chaos      │  Pumba (Docker)        │  SQLOS kill session │
  │  Circuit breaker           │  Resilience4j @CB      │  Same (app layer)   │
  │  Metastable failure fix    │  Circuit breaker OPEN  │  Same (app layer)   │
  │  Clock skew concern        │  NTP on all nodes      │  NTP on all nodes   │
  │  Logical time ordering     │  event_id BIGSERIAL    │  IDENTITY + ROWVER  │
  │  Formal methods support    │  External (TLA+)       │  External (TLA+)    │
  │  Jepsen-style testing      │  PostgreSQL tested      │  Not Jepsen-tested  │
  │  Failure detection time    │  loop_wait=10s (Patron)│  AG health timeout  │
  │  Split-brain prevention    │  etcd quorum lease     │  WSFC quorum vote   │
  │  Week 7 SQL coverage       │  100%                  │  ~80% ✅            │
  │  Key gap                   │  Toxiproxy works same  │  Chaos tooling diff │
  └────────────────────────────┴───────────────────────┴─────────────────────┘
```

---

## Table of Contents
1. [Weekly Schedule](#1-weekly-schedule)
2. [Monday — Partial Failures + Unreliable Clocks (30m+30m)](#2-monday)
3. [Tuesday — Metastable Failure + Circuit Breaker (30m+30m)](#3-tuesday)
4. [Wednesday — Formal Methods + TLA+ Reading (30m+30m)](#4-wednesday)
5. [Thursday — Full Chaos Lab: Toxiproxy + Recovery (60m)](#5-thursday)
6. [Friday — SQL Server Always On Failure Under Load (60m)](#6-friday)
7. [Key Tradeoffs](#7-key-tradeoffs)
8. [Self-Assessment](#8-self-assessment)
9. [Further Reading](#9-further-reading)

---

## 1. Weekly Schedule

```
┌──────────┬────────────────┬───────────────────────────────────────────────┐
│  Day     │  Split         │  Content                                      │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Monday  │  30m + 30m     │  DDIA Ch.9 partial failures · unreliable clocks│
│          │                │  Lab: Toxiproxy setup + first latency inject   │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Tuesday │  30m + 30m     │  Metastable failure theory · circuit breaker   │
│          │                │  Lab: Resilience4j @CircuitBreaker state demo  │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Wednesday│ 30m + 30m     │  Formal methods + TLA+ spec reading           │
│           │               │  Lab: read Raft TLA+ spec + etcd leader kill  │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Thursday│  60m lab       │  Full chaos: latency → packet loss → kill      │
│          │                │  Verify: ledger invariants hold under chaos    │
├──────────┼────────────────┼───────────────────────────────────────────────┤
│  Friday  │  60m SQL Server│  Always On AG failure under pgbench-equiv load │
│          │                │  Deadlock injection · Resource Governor limits  │
└──────────┴────────────────┴───────────────────────────────────────────────┘
```

---

## 2. Monday — Partial Failures + Unreliable Clocks

### Theory (30 min)

DDIA Ch.9 begins with a critical insight that separates distributed systems thinking from single-machine thinking: in a distributed system, you cannot know whether a remote operation succeeded or failed. The request might have been lost, the node might have processed it and crashed, or the response might have been delayed. A timeout tells you nothing definitive.

This is why idempotency (Week 6) is non-negotiable: you must design every operation so that running it twice has the same effect as running it once. If you can't retry safely, your system cannot be reliable.

### Lab (30 min) — Toxiproxy Setup

```yaml
# Add to docker-compose.yml
toxiproxy:
  image: ghcr.io/shopify/toxiproxy:2.9.0
  container_name: toxiproxy
  networks: [ddia-net]
  ports:
    - "8474:8474"   # Toxiproxy API
    - "5555:5555"   # Proxy port for PostgreSQL
  deploy:
    resources:
      limits:
        memory: 128M
```

```bash
docker compose up toxiproxy -d

# Create proxy: toxiproxy:5555 → pg-primary:5432
curl -X POST http://localhost:8474/proxies \
  -H 'Content-Type: application/json' \
  -d '{"name":"postgres","listen":"0.0.0.0:5555","upstream":"pg-primary:5432","enabled":true}'

# Test proxy works (route Spring Boot through :5555 instead of :5432)
docker exec -it pg-primary psql \
  -h toxiproxy -p 5555 -U ddia -d labdb \
  -c "SELECT version();"

# ① Add 200ms latency
curl -X POST http://localhost:8474/proxies/postgres/toxics \
  -H 'Content-Type: application/json' \
  -d '{"name":"pg-latency","type":"latency","attributes":{"latency":200,"jitter":50}}'

# Run pgbench through toxiproxy — observe p99 latency increase
docker exec -it pg-primary pgbench -h toxiproxy -p 5555 \
  -U ddia -d labdb -c 10 -j 2 -T 30 2>&1 | grep latency

# Remove toxic
curl -X DELETE http://localhost:8474/proxies/postgres/toxics/pg-latency
```

---

## 3. Tuesday — Metastable Failure + Circuit Breaker

### Lab (30 min) — Resilience4j Circuit Breaker

```java
// application.yml
resilience4j:
  circuitbreaker:
    instances:
      postgres-cb:
        slidingWindowSize: 10
        failureRateThreshold: 50
        waitDurationInOpenState: 30s
        permittedNumberOfCallsInHalfOpenState: 1
        recordExceptions:
          - java.sql.SQLException
          - org.springframework.dao.DataAccessException

// AccountService.java
@Service
public class AccountService {

    @CircuitBreaker(name = "postgres-cb", fallbackMethod = "getAccountFallback")
    @Retry(name = "postgres-retry")
    public Account getAccount(long accountId) {
        return accountRepository.findById(accountId)
            .orElseThrow(() -> new AccountNotFoundException(accountId));
    }

    public Account getAccountFallback(long accountId, Exception ex) {
        // Circuit is OPEN: fail fast, DB gets breathing room
        log.warn("Circuit OPEN for account {}: {}", accountId, ex.getMessage());
        throw new ServiceUnavailableException("Account service temporarily unavailable");
    }
}
```

```bash
# Inject 100% failure rate on PostgreSQL connection
curl -X POST http://localhost:8474/proxies/postgres/toxics \
  -d '{"name":"pg-reset","type":"reset_peer","attributes":{"timeout":100}}'

# Send 10 requests → circuit breaker opens after 5 failures
for i in $(seq 1 15); do
  curl -s -o /dev/null -w "Request $i: HTTP %{http_code}\n" \
    http://localhost:8080/api/accounts/1
done
# Requests 1-5: HTTP 500 (real failures, circuit counting)
# Requests 6-15: HTTP 503 (circuit OPEN, fail fast — no DB hit)

# Remove toxic — DB recovers
curl -X DELETE http://localhost:8474/proxies/postgres/toxics/pg-reset

# Wait 30s (waitDurationInOpenState)
sleep 31

# Circuit enters HALF-OPEN — next request probes DB
curl -s -o /dev/null -w "Probe: HTTP %{http_code}\n" \
  http://localhost:8080/api/accounts/1
# HTTP 200 → circuit → CLOSED ✅ (DB recovered)
```

---

## 4. Wednesday — Formal Methods + TLA+

### Theory (30 min) — Reading the Raft TLA+ Spec

TLA+ (Temporal Logic of Actions) is the formal specification language used by Amazon (AWS S3, DynamoDB, EC2), Microsoft (Azure Storage), and the etcd team to verify distributed algorithms before implementing them. DDIA 2nd ed adds a section on formal methods (Ch.9 p.378) explaining why exhaustive model checking finds bugs that testing cannot.

```
Key TLA+ concepts you need to recognise:
VARIABLES:  the state of the system
INIT:       initial state predicate
Next:       all possible state transitions
Spec:       INIT /\ [][Next]_vars
Invariant:  property that must hold in ALL states
Liveness:   property that must EVENTUALLY hold

Reading the Raft spec (github.com/ongardie/raft.tla):
Leader election invariant:
\A i,j \in Server: state[i] = Leader /\ state[j] = Leader
                    => i = j  (AtMostOneLeaderPerTerm)

This says: in ALL reachable states, if both i and j think they are
Leader, then they must be the same server. TLA+ model checker
verifies this across every possible message ordering and crash.
```

### Lab (30 min) — etcd Leader Kill + Recovery Observation

```bash
# Observe what happens when etcd leader is killed
# (practical verification of Raft safety properties)

# Find current etcd leader
docker exec -it etcd1 etcdctl \
  --endpoints=http://etcd1:2379,http://etcd2:2379,http://etcd3:2379 \
  endpoint status --write-out=table

# Watch Patroni before kill
docker exec -it pg-primary patronictl \
  -c /etc/patroni/config.yml list

# Kill etcd leader (simulate machine failure)
LEADER_CONTAINER=$(docker exec etcd1 etcdctl \
  --endpoints=http://etcd1:2379 endpoint status \
  --write-out=json 2>/dev/null | python3 -c \
  "import sys,json; d=json.load(sys.stdin); \
   print('etcd1' if d[0]['Status']['leader']==d[0]['Status']['header']['member_id'] else 'etcd2')")
docker stop $LEADER_CONTAINER

# Observe: etcd elects new leader within 1-2 election timeouts (~1-2s)
sleep 3
docker exec -it etcd2 etcdctl \
  --endpoints=http://etcd2:2379,http://etcd3:2379 \
  endpoint status --write-out=table
# New leader elected ✅

# Patroni still functioning (uses remaining 2 etcd nodes — quorum maintained)
docker exec -it pg-primary patronictl \
  -c /etc/patroni/config.yml list
# PostgreSQL cluster unaffected ✅

# Restart etcd leader
docker start $LEADER_CONTAINER

# Verify: cluster health restored
docker exec -it etcd1 etcdctl \
  --endpoints=http://etcd1:2379,http://etcd2:2379,http://etcd3:2379 \
  endpoint health
```

---

## 5. Thursday — Full Chaos Lab

```bash
# ═══════════════════════════════════════════════════════════════
# CHAOS SCENARIO 1: 200ms PostgreSQL latency → circuit breaker
# ═══════════════════════════════════════════════════════════════
curl -X POST http://localhost:8474/proxies/postgres/toxics \
  -d '{"name":"latency","type":"latency","attributes":{"latency":200,"jitter":50}}'

# Load test through toxiproxy
docker exec -it pg-primary pgbench \
  -h toxiproxy -p 5555 -U ddia -d labdb \
  -c 50 -j 4 -T 60 -r 2>&1 | tee /tmp/chaos_latency.txt

curl -X DELETE http://localhost:8474/proxies/postgres/toxics/latency

# ═══════════════════════════════════════════════════════════════
# CHAOS SCENARIO 2: 10% packet loss → retry storm verification
# ═══════════════════════════════════════════════════════════════
curl -X POST http://localhost:8474/proxies/postgres/toxics \
  -d '{"name":"loss","type":"latency","attributes":{"latency":0,"jitter":0}}'
# Simulated via connection reset on random requests

# ═══════════════════════════════════════════════════════════════
# CHAOS SCENARIO 3: Verify ledger balance invariant under chaos
# ═══════════════════════════════════════════════════════════════
# Set known starting balance
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "UPDATE lab.accounts_sharded SET balance=10000 WHERE account_id=1;"

# Inject latency chaos while running 1000 debit transactions
curl -X POST http://localhost:8474/proxies/postgres/toxics \
  -d '{"name":"chaos","type":"latency","attributes":{"latency":150,"jitter":100}}'

for i in $(seq 1 1000); do
  curl -s -X POST http://localhost:8080/api/payments \
    -H 'Content-Type: application/json' \
    -d "{\"account_id\":1,\"amount\":1,\"idempotency_key\":\"chaos-$i\"}" &
done
wait

curl -X DELETE http://localhost:8474/proxies/postgres/toxics/chaos

# Verify: balance = 10000 - (successful_debits × 1)
# No balance goes negative, no double-debits
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "SELECT balance, version FROM lab.accounts_sharded WHERE account_id=1;"

# Verify: processed_events count = unique successful operations
docker exec -it pg-primary psql -U ddia -d labdb \
  -c "SELECT count(*) FROM lab.processed_events WHERE processor_group='payment';"

# Balance + processed_events count must be consistent ✅
# This proves: idempotency + circuit breaker = chaos-resilient system

docker cp pg-primary:/tmp/chaos_latency.txt \
  C:\ddia-study\week7\results\chaos_latency_result.txt
```

---

## 6. Friday — SQL Server Always On Failure Under Load

```sql
-- Connect to sqlsv-primary :1433

-- ① Start a load on SQL Server (equivalent of pgbench chaos)
-- Run in background via separate session

-- ② Resource Governor (SQL Server latency injection)
-- Limit CPU for a workload group to simulate overload
CREATE RESOURCE POOL chaos_pool
    WITH (MAX_CPU_PERCENT = 10);  -- Limit to 10% CPU

CREATE WORKLOAD GROUP chaos_group
    USING chaos_pool;

CREATE FUNCTION dbo.fn_chaos_classifier()
RETURNS SYSNAME WITH SCHEMABINDING AS
BEGIN
  RETURN CASE WHEN APP_NAME() = 'pgbench-chaos'
              THEN 'chaos_group'
              ELSE 'default' END
END;

ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = dbo.fn_chaos_classifier);
ALTER RESOURCE GOVERNOR RECONFIGURE;
GO

-- ③ Observe blocking under load
SELECT
    r.session_id,
    r.blocking_session_id,
    r.wait_type,
    CAST(r.wait_time / 1000.0 AS DECIMAL(10,2)) AS wait_sec,
    r.status,
    LEFT(qt.text, 80) AS query_text
FROM sys.dm_exec_requests r
CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) qt
WHERE r.session_id > 50
  AND r.wait_type IS NOT NULL
ORDER BY r.wait_time DESC;
GO

-- ④ Always On AG failover under load (= Patroni failover in Week 4)
-- (Run from sqlsv-replica)
ALTER AVAILABILITY GROUP [DDIA_AG] FAILOVER;
GO

-- Measure: how long until application reconnects and writes resume
-- Compare with Patroni: target <30s for both

-- ⑤ Clean up Resource Governor
ALTER RESOURCE GOVERNOR DISABLE;
DROP RESOURCE POOL chaos_pool;
DROP WORKLOAD GROUP chaos_group;
GO
```

---

## 7. Key Tradeoffs

**Timeouts are the only way to detect failures — but they don't tell you what happened.** DDIA Ch.9: when a timeout fires, the remote operation may have succeeded, failed, or still be in progress. This ambiguity is why idempotency is mandatory. Never design a non-idempotent operation that is called over a network with retries.

**Circuit breakers prevent metastable failure — but they require careful tuning.** Too aggressive (opens after 2 failures): normal transient errors trip the circuit unnecessarily. Too conservative (requires 50 failures): the DB is under severe load before the circuit opens. Tune `slidingWindowSize`, `failureRateThreshold`, and `waitDurationInOpenState` based on your observed failure patterns, not defaults.

**Formal methods find bugs that tests cannot — at the cost of specification time.** TLA+ model checking exhaustively explores all possible interleavings of concurrent operations. It found the famous DynamoDB bug (incorrect data loss under specific partition scenario) before deployment. The cost: you must write a formal spec before you can check it. This pays off for consensus algorithms and distributed protocols; less so for simple CRUD services.

**Wall clocks cannot order distributed events.** NTP synchronises clocks to within 1–50ms on a LAN, but that margin is larger than many distributed operations. Use monotonic counters (database sequences, Kafka offsets, Lamport timestamps) for event ordering — never `System.currentTimeMillis()`.

---

## 8. Self-Assessment

1. You send a payment request to your payment service. After 500ms you get a timeout. List four possible explanations for what happened. For each, explain what happens if you retry. Why is idempotency the only safe solution?

2. Explain the metastable failure pattern. Draw the feedback loop. What two mechanisms break the loop? How does a circuit breaker help the database recover?

3. Toxiproxy injects 200ms latency into PostgreSQL connections. Your Spring Boot service has a 300ms connection timeout. What happens to in-flight requests? What happens to the circuit breaker?

4. Why can't you use `System.currentTimeMillis()` to order events from two different services? Give a concrete example of silent data loss with LWW + clock skew.

5. Explain the TLA+ invariant `AtMostOneLeaderPerTerm` for Raft. What distributed system bug does this prevent? How does etcd's quorum requirement enforce this invariant at runtime?

---

## 9. Further Reading

| Pages | Topic |
|---|---|
| Ch.9 pp.341–354 | Partial failures, unreliable networks |
| Ch.9 pp.354–373 | Unreliable clocks, process pauses |
| Ch.9 pp.373–381 | Knowledge, truth and lies |
| Ch.9 pp.378–384 | Formal Methods + Randomized Testing (NEW) |

- [Toxiproxy](https://github.com/Shopify/toxiproxy) — network condition injection for testing
- [Resilience4j](https://resilience4j.readme.io/docs/circuitbreaker) — circuit breaker, retry, bulkhead for Spring Boot
- [TLA+ Raft Spec](https://github.com/ongardie/raft.tla) — formal specification of Raft consensus
- [Jepsen](https://jepsen.io/analyses) — distributed systems correctness analyses (real bugs found)
- [Metastable Failures paper](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf) — Bronson et al., 2021
- **"Release It! 2nd Edition"** — Michael Nygard — circuit breaker, bulkhead, timeout patterns

**Next Week Preview:** Week 8 — DDIA Ch.10 Consistency & Consensus (completely rewritten in 2nd ed): linearizability, causal consistency, ID generators + Logical Clocks (NEW), Snowflake-style ID generation, etcd Raft deep dive. SQL Server Sequence objects + ROWVERSION logical clocks.
