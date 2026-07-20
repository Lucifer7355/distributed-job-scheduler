# Distributed Job Scheduler

A production-style **distributed job scheduler** inspired by Quartz, Kubernetes CronJobs, and Airflow — built for portfolio and system-design interviews.

### Design docs
- **[HLD — High Level Design](docs/HLD.md)** — architecture, data flows, scaling, failure modes
- **[LLD — Low Level Design](docs/LLD.md)** — entities, UML, patterns, SOLID, thread safety, class APIs

## Why interviewers love this

| Feature | How it's implemented |
|---|---|
| Recurring jobs | Unix cron + leader-only dispatcher |
| Delayed / one-shot jobs | `runAt` + Redis priority queue |
| Retry | Exponential backoff with cap |
| Failure recovery | Heartbeat expiry → re-queue orphaned `RUNNING` jobs |
| Priority queues | Redis sorted set scored by priority + time |
| Dead Letter Queue | Redis list + Postgres `DEAD_LETTER` status |
| Horizontal scaling | Stateless workers competing on Redis |
| Leader election | Redis `SET NX` lease with renewal |
| Heartbeat | Redis TTL keys per worker |
| Distributed locks | Redis lock token + compare-and-delete |
| Exactly-once execution | Redis lock **+** Postgres status claim **+** unique `execution_token` |
| Store | **Postgres** (source of truth), **Redis** (coordination), **Kafka** (events) |

## Architecture

```
                 ┌─────────────────┐
   REST API ───► │  Scheduler Node │ ◄───┐
                 │  (any replica)  │     │ horizontal scale
                 └────────┬────────┘     │
          ┌───────────────┼──────────────┘
          ▼               ▼               ▼
   ┌────────────┐  ┌────────────┐  ┌────────────┐
   │  Postgres  │  │   Redis    │  │   Kafka    │
   │ definitions│  │ queues     │  │ job events │
   │ instances  │  │ locks      │  │            │
   │            │  │ leader     │  │            │
   │            │  │ heartbeat  │  │            │
   └────────────┘  └────────────┘  └────────────┘
```

**Leader** (one node): ticks cron definitions and enqueues due firings.  
**Workers** (all nodes): claim jobs from Redis, execute handlers, retry or DLQ on failure.

### Exactly-once claim path

1. Pop candidate id from Redis ZSET (best-effort).
2. Acquire Redis lock `djs:lock:job:{id}`.
3. Transition row `QUEUED|RETRYING → RUNNING` in Postgres (optimistic / status-gated).
4. Execute handler; on success mark `SUCCEEDED`.
5. On failure: backoff → `RETRYING`, or exhaust → `DEAD_LETTER`.

## Tech stack

- Java 21, Spring Boot 3.4
- Postgres 16 + Flyway
- Redis 7
- Kafka (Confluent 7.6)
- cron-utils

## Quick start

### 1. Start infrastructure

```bash
docker compose up -d
```

Wait until Postgres, Redis, and Kafka are healthy.

### 2. Run the scheduler

```bash
# Windows (PowerShell) — if mvn is not on PATH:
$env:Path = "$env:USERPROFILE\apache-maven\apache-maven-3.9.9\bin;" + $env:Path

mvn spring-boot:run
```

App listens on **http://localhost:8080**.

### 3. Scale horizontally (optional)

```bash
# terminal 1
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8080 --djs.node-id=node-1

# terminal 2
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081 --djs.node-id=node-2
```

Only one node holds the Redis leader lease; both process jobs.

## API examples

### One-shot / immediate

```bash
curl -X POST http://localhost:8080/api/v1/jobs ^
  -H "Content-Type: application/json" ^
  -d "{\"name\":\"hello\",\"handler\":\"echo\",\"payload\":\"hi\",\"type\":\"ONCE\",\"priority\":\"HIGH\"}"
```

### Delayed

```bash
curl -X POST http://localhost:8080/api/v1/jobs ^
  -H "Content-Type: application/json" ^
  -d "{\"name\":\"later\",\"handler\":\"echo\",\"payload\":\"delayed\",\"type\":\"DELAYED\",\"runAt\":\"2026-07-20T12:00:00Z\"}"
```

### Recurring (every 5 minutes)

```bash
curl -X POST http://localhost:8080/api/v1/jobs ^
  -H "Content-Type: application/json" ^
  -d "{\"name\":\"heartbeat-cron\",\"handler\":\"echo\",\"payload\":\"tick\",\"type\":\"RECURRING\",\"cronExpression\":\"*/5 * * * *\",\"priority\":\"NORMAL\"}"
```

### Retry → Dead Letter demo

```bash
curl -X POST http://localhost:8080/api/v1/jobs ^
  -H "Content-Type: application/json" ^
  -d "{\"name\":\"will-fail\",\"handler\":\"fail\",\"payload\":\"boom\",\"type\":\"ONCE\",\"maxAttempts\":3,\"initialBackoffMs\":500}"
```

Then inspect:

```bash
curl http://localhost:8080/api/v1/instances?status=DEAD_LETTER
curl http://localhost:8080/api/v1/cluster/status
```

## Built-in handlers

| Handler | Behavior |
|---|---|
| `echo` | Logs payload |
| `sleep` | Sleeps N ms (payload = millis) |
| `fail` | Always throws (retry / DLQ demo) |

Register your own by implementing `JobHandler` as a Spring `@Component`.

## Project layout

```
src/main/java/com/djs/
  api/           REST controllers + DTOs
  config/        Redis, scheduler, exception handler
  domain/        JobDefinition, JobInstance, RetryPolicy, enums
  engine/        LeaderScheduler, JobWorker, ExactlyOnceGuard, recovery
  handler/       Pluggable job executors
  store/         Postgres repos, Redis queue/lock/leader/heartbeat, Kafka publisher
```

## Tests

```bash
mvn test
```

## Design talking points (interview)

1. **Why Postgres + Redis?** Durable truth in SQL; low-latency coordination in Redis.
2. **Why Kafka?** Async fan-out for audit / metrics / downstream triggers — not on the critical claim path.
3. **Leader election vs all-active workers?** Scheduling (cron materialization) is leader-only; execution is all-active.
4. **Exactly-once caveats?** At-least-once delivery with idempotent claim; true exactly-once needs idempotent handlers too.
5. **Failure domains?** Worker crash → heartbeat TTL → recovery re-queue; leader crash → lease expiry → new leader.

---

Built as a resume / portfolio project demonstrating distributed systems fundamentals.
