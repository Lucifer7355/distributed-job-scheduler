# High Level Design (HLD) — Distributed Job Scheduler

> Portfolio / interview document. Maps to the running Spring Boot implementation in this repo.

---

## 1. Problem Understanding

Build a **horizontally scalable job scheduler** that can:

- Fire one-shot, delayed, and recurring (cron) jobs
- Survive worker/leader crashes
- Avoid duplicate execution across nodes
- Persist job state durably and emit lifecycle events

Comparable systems: **Quartz** (scheduling), **Kubernetes CronJobs** (distributed cron), **Airflow** (orchestration + retries/DLQ mindset).

---

## 2. Goals & Non-Goals

### Goals
- Reliable scheduling + execution across N identical nodes
- At-most-one **active** execution per job instance (practical exactly-once claim)
- Observable lifecycle (status API + Kafka events)
- Local demo via Docker Compose (Postgres + Redis + Kafka)

### Non-Goals (v1)
- Multi-tenant RBAC / auth
- DAG / dependency graphs (Airflow-style task graphs)
- Exactly-once **side effects** inside user handlers (handlers must be idempotent)
- Cross-region active-active with conflict resolution

---

## 3. Functional Requirements

| ID | Requirement |
|----|-------------|
| F1 | Create ONCE / DELAYED / RECURRING jobs via REST |
| F2 | Priority-based dispatch (LOW → CRITICAL) |
| F3 | Exponential backoff retries with configurable max attempts |
| F4 | Dead Letter Queue after retries exhausted |
| F5 | Leader-elected cron materialization (no duplicate firings) |
| F6 | Worker heartbeat + orphan recovery |
| F7 | Distributed lock during execution claim |
| F8 | Persist definitions & instances in Postgres |
| F9 | Publish lifecycle events to Kafka |
| F10 | Cluster status API (leader, queue depth, DLQ, heartbeats) |

---

## 4. Non-Functional Requirements

| ID | Requirement | Target |
|----|-------------|--------|
| N1 | Availability | Workers continue if one node dies; new leader within lease TTL (~10s) |
| N2 | Scalability | Add nodes → more execution throughput (queue consumers) |
| N3 | Durability | Job state survives process restart (Postgres) |
| N4 | Consistency | Claim is status-gated in DB; lock prevents concurrent execute |
| N5 | Latency | Poll interval ~500ms; leader tick ~1s |
| N6 | Observability | REST status + Kafka topic `djs.job.events` |

---

## 5. Assumptions

1. Clocks are roughly synchronized (NTP); cron computed in UTC.
2. Handlers are short-to-medium (seconds/minutes), not multi-hour batch unless lock TTL raised.
3. Redis is trusted coordination store (AOF enabled in compose).
4. Kafka outage must not block job success path (publish is best-effort / logged on failure).
5. Single Postgres primary (no multi-master).

---

## 6. High-Level Architecture

```
                         ┌─────────────────────────────────────────┐
                         │         Clients / Interview Demo        │
                         │         REST  /api/v1/*                 │
                         └────────────────────┬────────────────────┘
                                              │
              ┌───────────────────────────────┼───────────────────────────────┐
              │                               │                               │
              ▼                               ▼                               ▼
     ┌─────────────────┐           ┌─────────────────┐           ┌─────────────────┐
     │  Scheduler Node │           │  Scheduler Node │           │  Scheduler Node │
     │  API + Worker   │           │  API + Worker   │           │  API + Worker   │
     │  (+ Leader?)    │           │  (+ Leader?)    │           │  (+ Leader?)    │
     └────────┬────────┘           └────────┬────────┘           └────────┬────────┘
              │                               │                               │
      ┌───────┴───────────────┬───────────────┴───────────────┬───────────────┘
      ▼                       ▼                               ▼
┌───────────┐           ┌───────────┐                   ┌───────────┐
│ Postgres  │           │   Redis   │                   │   Kafka   │
│ definitions│           │ ready ZSET│                   │ job.events│
│ instances │           │ DLQ list  │                   └───────────┘
│           │           │ locks     │
│           │           │ leader    │
│           │           │ heartbeat │
└───────────┘           └───────────┘
```

### Component responsibilities

| Component | Responsibility |
|-----------|----------------|
| **API layer** | Accept job create/list; expose cluster status |
| **LeaderScheduler** | Only on leader: materialize due cron/delayed definitions into instances |
| **JobWorker** | All nodes: dequeue, claim, execute, retry/DLQ |
| **ExactlyOnceGuard** | Redis lock + DB status transition |
| **FailureRecoveryService** | Requeue RUNNING jobs whose worker heartbeat is dead |
| **Postgres** | Source of truth |
| **Redis** | Coordination plane |
| **Kafka** | Async event bus |

---

## 7. Capacity & Scaling Model

```
Throughput ≈ (nodes × workers_per_node × batch_size) / avg_handler_latency
```

- **Scale out execution:** add app replicas (more workers compete on Redis queue).
- **Scale scheduling:** still one leader; cron volume is usually much lower than execution volume.
- **Bottlenecks:** Postgres writes on claim/complete; Redis ZSET ops; slow handlers holding locks.

---

## 8. Data Flow (HLD sequences)

### 8.1 Create immediate job

```
Client → API → JobService
              → INSERT JobDefinition (Postgres)
              → INSERT JobInstance QUEUED (Postgres)
              → ZADD ready queue (Redis)
              → Kafka QUEUED event
Worker → ZPOP-like claim → lock → UPDATE RUNNING → execute → SUCCEEDED
```

### 8.2 Recurring cron

```
Leader tick → SELECT definitions WHERE next_run_at <= now
           → enqueue JobInstance
           → next_run_at = nextCron(cron, now)
Workers execute instances independently of leader
```

### 8.3 Failure → retry → DLQ

```
Handler throws
  → if attempt < max: status=RETRYING, available_at=now+backoff, ZADD again
  → else: status=DEAD_LETTER, LPUSH dlq
```

### 8.4 Worker crash recovery

```
Worker dies mid RUNNING
Heartbeat key expires
Recovery job finds stale RUNNING + dead heartbeat
  → RETRYING + re-enqueue
```

---

## 9. Consistency Model

| Concern | Guarantee |
|---------|-----------|
| Cron firing | Leader-only → single materialization per due window |
| Job execution | Lock + status claim → one RUNNING owner |
| Dual pop race | Loser of lock/claim requeues or no-ops |
| Kafka | At-least-once events; not transactional with DB (outbox optional future) |

**Important interview line:**  
We provide **exactly-once claim / single active execution**. End-to-end exactly-once side effects require **idempotent handlers**.

---

## 10. Failure Modes & Mitigations

| Failure | Effect | Mitigation |
|---------|--------|------------|
| Worker crash | Job stuck RUNNING | Heartbeat TTL + recovery |
| Leader crash | Cron pauses briefly | Lease expiry → new leader |
| Redis brief outage | No dequeue/lock | Jobs remain in Postgres; resume when Redis back |
| Postgres down | No durable claim | API/workers fail fast (correct) |
| Kafka down | Missing events | Logged; execution continues |
| Poison message | Infinite fail | Max attempts → DLQ |
| Split brain leader | Rare with Redis single primary | Short lease; only one SET NX winner |

---

## 11. Deployment Topology

```
docker compose:  postgres :5432
                 redis    :6379
                 kafka    :9092 (+ zookeeper)

app:  java -jar / mvn spring-boot:run
      scale: N processes with unique djs.node-id + ports
```

Suggested prod additions (not in v1): Redis Sentinel/Cluster, Postgres HA, Kafka ACLs, authn/authz, metrics dashboards, transactional outbox.

---

## 12. API Surface (system interface)

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/api/v1/jobs` | Create definition (+ maybe first instance) |
| GET | `/api/v1/jobs` | List definitions |
| GET | `/api/v1/jobs/{id}` | Get definition |
| GET | `/api/v1/instances/{id}` | Get execution |
| GET | `/api/v1/instances?status=` | Filter by status |
| GET | `/api/v1/cluster/status` | Leader, queues, heartbeats, counts |

---

## 13. Technology Choices (why)

| Choice | Why |
|--------|-----|
| Postgres | ACID status transitions, queryable history |
| Redis | Sub-ms locks/queues/leader election |
| Kafka | Decouple observability & downstream triggers |
| Spring Boot | Fast portfolio delivery, DI, scheduling |
| Flyway | Versioned schema for interviews/demos |

---

## 14. Future HLD Extensions

1. **Transactional outbox** for DB↔Kafka atomicity  
2. **Sharded queues** by tenant/priority lane  
3. **DAG scheduler** (Airflow-like dependencies)  
4. **Calendar / timezone-aware cron**  
5. **Pause/resume/cancel** APIs with fence tokens  
6. **Prometheus metrics** + OpenTelemetry traces  

---

## 15. HLD Summary Diagram (control vs data plane)

```
                 CONTROL PLANE                         DATA PLANE
     ┌─────────────────────────────┐        ┌─────────────────────────────┐
     │ Leader election (Redis)     │        │ Job instances (Postgres)    │
     │ Cron tick (LeaderScheduler) │        │ Ready queue (Redis ZSET)    │
     │ Heartbeat registry          │        │ Handler execution           │
     │ Recovery scanner            │        │ Retry / DLQ transitions     │
     └─────────────────────────────┘        └─────────────────────────────┘
```

See also: [`docs/LLD.md`](LLD.md) for class-level design, patterns, thread safety, and APIs.
