# Low Level Design (LLD) — Distributed Job Scheduler

> Class/module-level design matching the Java 21 + Spring Boot codebase.

Related: [`HLD.md`](HLD.md)

---

## 1. Problem Understanding

Design the **classes, entities, APIs, concurrency controls, and patterns** for a distributed scheduler where multiple JVM processes share Postgres + Redis + Kafka and must not double-execute the same `JobInstance`.

---

## 2. Functional Requirements (LLD-scoped)

1. Persist `JobDefinition` and `JobInstance`
2. Enqueue/dequeue with priority
3. Claim with distributed lock + DB transition
4. Execute via pluggable `JobHandler`
5. Retry with backoff / move to DLQ
6. Leader-only due-job materialization
7. Heartbeat + orphan recovery
8. REST + Kafka notifications

---

## 3. Non-Functional Requirements (LLD-scoped)

- Thread-safe scheduled tasks inside one JVM
- Safe across JVMs (Redis + DB constraints)
- Clear separation: API / engine / store / handler
- Testable pure logic (cron next, backoff, priority score)

---

## 4. Assumptions

- Spring `@Scheduled` pool size ≥ 4 (`AppConfig.taskScheduler`)
- Optimistic `@Version` on entities for concurrent updates
- Unix cron via `cron-utils`
- Handler names unique in `JobHandlerRegistry`

---

## 5. End-to-End Flow (class level)

### Create ONCE job (due now)

```
JobController.create
  → JobService.create
      → JobDefinitionRepository.save
      → JobService.enqueueFromDefinition
          → JobInstanceRepository.save (QUEUED)
          → PriorityJobQueue.enqueue
          → KafkaJobEventPublisher.publish("QUEUED")
```

### Worker execute

```
JobWorker.pollAndExecute (scheduled)
  → HeartbeatRegistry.beat
  → PriorityJobQueue.claimNext
  → ExactlyOnceGuard.tryClaim
        → DistributedLock.tryAcquire
        → JobExecutionService.claim  (QUEUED|RETRYING → RUNNING)
  → JobHandlerRegistry.require(handler).execute
  → JobExecutionService.markSuccess | markFailure
  → ExactlyOnceGuard.releaseLock
```

### Leader cron fire

```
LeaderScheduler.tick
  → LeaderElection.tryBecomeLeader
  → JobDefinitionRepository.findDue
  → JobService.enqueueFromDefinition
  → update nextRunAt via JobService.nextCronInstant
```

### Recovery

```
FailureRecoveryService.recoverOrphanedJobs
  → JobInstanceRepository.findStaleRunning
  → HeartbeatRegistry.isAlive?
  → JobExecutionService.requeueOrphan
```

---

## 6. Core Entities

### 6.1 `JobDefinition`

| Aspect | Detail |
|--------|--------|
| **Responsibilities** | Blueprint: handler, payload, type, cron/runAt, retry policy, nextRunAt, enabled |
| **Associations** | 1 definition → 0..N instances (by `definitionId`) |
| **Cardinality** | 1:N with `JobInstance` |
| **Ownership** | System-owned aggregate root for scheduling config |
| **Lifecycle** | Created via API → enabled → nextRunAt advanced (recurring) or cleared (once) |
| **Aggregation vs Composition** | Aggregates embedded `RetryPolicy` (composition-like embed) |
| **Inheritance** | None (type via `JobType` enum) |

### 6.2 `JobInstance`

| Aspect | Detail |
|--------|--------|
| **Responsibilities** | Single execution attempt trail: status, attempt, workerId, errors, token |
| **Associations** | N:1 `JobDefinition` |
| **Cardinality** | Many instances per definition |
| **Ownership** | Owned by definition logically; physically separate table |
| **Lifecycle** | QUEUED → RUNNING → SUCCEEDED \| RETRYING → … → DEAD_LETTER |
| **Aggregation vs Composition** | Independent entity referencing definition id |
| **Inheritance** | None |

### 6.3 `RetryPolicy` (embeddable)

| Aspect | Detail |
|--------|--------|
| **Responsibilities** | maxAttempts, backoff parameters, `nextBackoffMs(attempt)` |
| **Associations** | Embedded in `JobDefinition` |
| **Lifecycle** | Immutable-ish config copied to instance as `maxAttempts` |

### 6.4 Enums

- `JobType`: ONCE, DELAYED, RECURRING  
- `JobStatus`: PENDING, SCHEDULED, QUEUED, RUNNING, SUCCEEDED, FAILED, RETRYING, CANCELLED, DEAD_LETTER  
- `Priority`: LOW(1), NORMAL(5), HIGH(10), CRITICAL(20)

---

## 7. UML

### 7.1 Domain + Engine (class diagram)

```
┌────────────────────┐       embeds        ┌──────────────┐
│   JobDefinition    │────────────────────▶│ RetryPolicy  │
└─────────┬──────────┘                     └──────────────┘
          │ 1
          │
          │ N
          ▼
┌────────────────────┐
│    JobInstance     │
└─────────┬──────────┘
          │
          │ used by
          ▼
┌────────────────────┐     uses      ┌──────────────────┐
│     JobWorker      │──────────────▶│ ExactlyOnceGuard │
└─────────┬──────────┘               └────────┬─────────┘
          │                                   │
          │                                   ▼
          │                          ┌──────────────────┐
          │                          │ DistributedLock  │
          │                          └──────────────────┘
          ▼
┌────────────────────┐
│ JobExecutionService│
└─────────┬──────────┘
          │
          ├──────────▶ JobInstanceRepository
          ├──────────▶ PriorityJobQueue
          └──────────▶ KafkaJobEventPublisher

┌────────────────────┐     uses      ┌──────────────────┐
│  LeaderScheduler   │──────────────▶│  LeaderElection  │
└─────────┬──────────┘               └──────────────────┘
          │
          └──────────▶ JobService

┌────────────────────┐
│JobHandlerRegistry  │──────▶ JobHandler ◀── Echo/Sleep/Fail
└────────────────────┘
```

### 7.2 Status state machine

```
                    ┌──────────┐
                    │  QUEUED  │
                    └────┬─────┘
                         │ claim
                         ▼
                    ┌──────────┐
           ┌───────│ RUNNING  │───────┐
           │       └──────────┘       │
     success│                    fail │
           ▼                          ▼
    ┌────────────┐            attempt < max?
    │ SUCCEEDED  │                   │
    └────────────┘          yes──────┴──────no
                             ▼               ▼
                      ┌──────────┐    ┌─────────────┐
                      │ RETRYING │───▶│ DEAD_LETTER │
                      └────┬─────┘    └─────────────┘
                           │ available_at reached
                           ▼
                        QUEUED path (re-claimed)
```

### 7.3 Sequence — exactly-once claim

```
Worker          RedisLock         Postgres              Handler
  │                │                 │                     │
  │ claimNext id   │                 │                     │
  │───────────────▶│                 │                     │
  │ tryAcquire     │                 │                     │
  │───────────────▶│                 │                     │
  │   OK token     │                 │                     │
  │◀───────────────│                 │                     │
  │ claim(id) QUEUED→RUNNING         │                     │
  │─────────────────────────────────▶│                     │
  │              row updated         │                     │
  │◀─────────────────────────────────│                     │
  │ execute                                              │
  │──────────────────────────────────────────────────────▶│
  │ markSuccess / markFailure                            │
  │─────────────────────────────────▶│                     │
  │ releaseLock    │                 │                     │
  │───────────────▶│                 │                     │
```

---

## 8. Folder / Package Structure

```
com.djs
├── DistributedJobSchedulerApplication
├── api/                 # REST controllers
│   └── dto/             # request/response records
├── config/              # Redis, scheduler pool, exception handler
├── domain/              # entities + enums + RetryPolicy
├── engine/              # orchestration: schedule, worker, claim, recovery
├── handler/             # Strategy implementations of JobHandler
└── store/               # Postgres repos + Redis + Kafka adapters
```

Only packages that exist are listed (no empty packages).

---

## 9. Pattern Selection

| Pattern | Used? | Reason |
|---------|-------|--------|
| **Singleton** | YES (Spring beans) | One `LeaderElection`, one queue adapter per node |
| **Builder** | NO | Records + setters sufficient; no complex telescoping construction |
| **Factory** | NO | Spring creates beans; no runtime product families |
| **Abstract Factory** | NO | Single stack (Redis/Postgres/Kafka), not swappable families in v1 |
| **Strategy** | YES | `JobHandler` implementations selected by name |
| **Template Method** | NO | No multi-step algorithm with hooks yet |
| **Chain of Responsibility** | NO | No middleware pipeline for handlers in v1 |
| **Observer** | YES (light) | Kafka publisher notifies external observers of lifecycle |
| **Decorator** | NO | No handler wrapping (metrics/retry wrappers could be future) |
| **Command** | NO | REST DTOs are not queued commands; instances are enough |
| **State** | YES (data-driven) | `JobStatus` drives transitions; not full State pattern classes |
| **Adapter** | YES | `PriorityJobQueue`, `DistributedLock`, `KafkaJobEventPublisher` adapt infra |
| **Facade** | YES | `JobService` / `JobExecutionService` facade multi-store ops |
| **Proxy** | NO | No remote stub / lazy entity proxy beyond JPA |
| **Composite** | NO | No job trees/DAGs |
| **Bridge** | NO | Abstraction/implementor split unnecessary |
| **Flyweight** | NO | Definitions are not mass-shared immutable flyweights |
| **Iterator** | NO | Standard JDK/Spring iteration enough |
| **Mediator** | NO | Engine services collaborate directly |
| **Memento** | NO | No undo snapshots |
| **Visitor** | NO | No dual dispatch over job graph |
| **Prototype** | NO | New instances created explicitly, not cloned |
| **Repository** | YES | `JobDefinitionRepository`, `JobInstanceRepository` |
| **Dependency Injection** | YES | Constructor injection throughout |
| **Registry** | YES | `JobHandlerRegistry` maps name → handler |
| **Circuit Breaker** | NO | Not wrapping external calls yet |

---

## 10. SOLID

| Principle | Where applied |
|-----------|----------------|
| **S** | `LeaderScheduler` only leads/fires; `JobWorker` only executes; `FailureRecoveryService` only recovers |
| **O** | New handlers via new `JobHandler` bean — no worker change |
| **L** | Handler implementations substitutable behind `JobHandler` |
| **I** | Narrow interfaces (`JobHandler` has `name` + `execute` only) |
| **D** | Engine depends on repositories/queue/lock abstractions (Spring-injected), not concrete Lettuce calls in business flow |

---

## 11. Thread Safety

### Shared mutable state

| State | Scope | Protection |
|-------|-------|------------|
| Redis leader key | Cluster | SET NX + TTL renew |
| Redis job lock | Cluster | tokenized SET NX |
| Redis ZSET queue | Cluster | atomic ZREM after read (best-effort; DB claim is authority) |
| `JobInstance.status` | Cluster | status gate + `@Version` |
| In-memory handler map | JVM | immutable after construction |
| Kafka producer | JVM | thread-safe producer client |

### Race conditions considered

1. **Two workers pop same id** — second ZREM fails or claim fails on status  
2. **Lock without DB claim** — released immediately on reject  
3. **Leader dual fire** — only lease holder runs `dispatchDueJobs`  
4. **Recovery vs live worker** — heartbeat check before requeue  
5. **Self-invocation @Transactional** — avoided by putting DB writes in `JobExecutionService`

### Deadlocks

No multi-lock ordering across resources. Single Redis lock key per job id; DB row lock via update. Low deadlock risk.

### Visibility

Status changes committed in Postgres before lock release; other nodes see committed state on next claim.

---

## 12. Concurrency Design Choices

| Approach | Decision |
|----------|----------|
| Java `synchronized` for cluster | ❌ insufficient across JVMs |
| DB `SELECT FOR UPDATE SKIP LOCKED` | possible alternative; v1 uses Redis queue + status claim |
| Redis Redlock multi-node | ❌ overkill with single Redis primary |
| Leader election library (etcd) | Redis lease keeps demo simple |

---

## 13. Key Class APIs (LLD contracts)

### `JobService`
- `JobDefinition create(CreateJobRequest)`
- `JobInstance enqueueFromDefinition(JobDefinition, Instant availableAt)`
- `Instant nextCronInstant(String cron, Instant after)`
- query helpers: get/list definitions & instances

### `ExactlyOnceGuard`
- `ClaimResult tryClaim(instanceId, workerId, ttl)`
- `void releaseLock(LockHandle)`

### `JobExecutionService`
- `Optional<JobInstance> claim(...)`
- `void markSuccess(...)`
- `void markFailure(...)`
- `void requeueOrphan(...)`

### `PriorityJobQueue`
- `enqueue(id, priority, availableAtMs)`
- `String claimNext(nowMs)`
- `moveToDeadLetter(id)` / `peekDeadLetters` / sizes

### `LeaderElection`
- `boolean tryBecomeLeader()`
- `boolean isLeader()`
- `String nodeId()` / `currentLeader()`

### `JobHandler`
- `String name()`
- `void execute(JobInstance) throws Exception`

---

## 14. Data Model (physical)

### `job_definitions`
`id, name, handler, payload, type, priority, cron_expression, run_at, max_attempts, initial_backoff_ms, max_backoff_ms, backoff_multiplier, enabled, next_run_at, created_at, updated_at, version`

### `job_instances`
`id, definition_id FK, name, handler, payload, status, priority, attempt, max_attempts, available_at, execution_token UK, worker_id, last_error, started_at, finished_at, created_at, updated_at, version`

Indexes: `(status, available_at)`, `(definition_id)`, unique `execution_token`.

### Redis keys
| Key | Type | Purpose |
|-----|------|---------|
| `djs:queue:ready` | ZSET | priority ready queue |
| `djs:queue:dlq` | LIST | dead letters |
| `djs:lock:{name}` | STRING | distributed locks |
| `djs:leader` | STRING | leader node id |
| `djs:heartbeat:{workerId}` | STRING | liveness |

### Kafka
Topic `djs.job.events` — JSON: `eventType`, `jobInstanceId`, `timestamp`, `details`.

---

## 15. Validation & Error Handling

- Bean validation on `CreateJobRequest` (`@NotBlank`, `@NotNull`)
- Unknown handler → 400
- `ApiExceptionHandler` → RFC 7807 `ProblemDetail`
- Handler exceptions → retry/DLQ path (not 500 to client; async execution)

---

## 16. Testability / Unit Tests

| Test | Verifies |
|------|----------|
| `RetryPolicyTest` | exponential backoff + cap |
| `PriorityOrderingTest` | score ordering critical > low; earlier > later |
| `CronSchedulingTest` | next fire after reference instant |

Integration tests (future): Testcontainers for Redis/Postgres claim races.

---

## 17. Edge Cases

1. Delayed job far future — stays on definition `nextRunAt` until leader fires  
2. Empty queue — worker no-ops  
3. Claim of non-due instance — reject + requeue  
4. Max attempts = 1 — first failure goes DLQ  
5. Handler unknown at runtime — should not happen if validated at create  
6. Leader demotion mid-tick — next tick other node continues; duplicate fire prevented by advancing `nextRunAt` under leader transaction (monitor clock skew)  
7. Very long handler — may exceed lock TTL; raise `djs.worker.lock-ttl-ms`

---

## 18. Complexity

| Operation | Time | Notes |
|-----------|------|-------|
| Enqueue | O(log N) | Redis ZADD |
| Claim next | O(log N) | ZRANGE + ZREM |
| DB claim | O(1) | PK lookup + update |
| Leader due scan | O(D) | D = due definitions (index helps) |
| Recovery scan | O(R) | R = stale RUNNING |

---

## 19. Trade-offs

| Decision | Pros | Cons |
|----------|------|------|
| Redis queue + DB truth | Fast + durable | Two systems to reason about |
| Leader-only cron | No duplicate firings | Brief pause on leader failover |
| Best-effort Kafka | Simple path | Possible missed events without outbox |
| Pop-then-claim | Simple code | Extra requeue on delay/race |
| Embedded retry policy | Locality | Changing policy mid-flight needs care |

---

## 20. Extensibility Points

1. Add `JobHandler` bean → new job type  
2. Swap `PriorityJobQueue` for Postgres `SKIP LOCKED`  
3. Add outbox table + relay for Kafka  
4. Add cancel/pause by status + fence token  
5. Introduce DAG `JobGraph` composite (future Airflow-like)

---

## 21. Interview Cheat Sheet (LLD)

- **Entities:** Definition vs Instance  
- **Patterns actually used:** Strategy, Registry, Repository, Adapter, Facade, DI, data-driven State  
- **Exactly-once:** Redis lock + Postgres status transition + unique execution token  
- **HA:** Leader lease + worker heartbeat recovery  
- **Scale:** All-active workers, single-active leader scheduler  

---

## 22. Mapping: LLD → Source Files

| Concept | File |
|---------|------|
| Definition/Instance | `domain/JobDefinition.java`, `domain/JobInstance.java` |
| Create/enqueue | `engine/JobService.java` |
| Leader | `engine/LeaderScheduler.java`, `store/LeaderElection.java` |
| Worker | `engine/JobWorker.java` |
| Claim | `engine/ExactlyOnceGuard.java`, `engine/JobExecutionService.java` |
| Recovery | `engine/FailureRecoveryService.java` |
| Queue/Lock/HB | `store/PriorityJobQueue.java`, `DistributedLock.java`, `HeartbeatRegistry.java` |
| Events | `store/KafkaJobEventPublisher.java` |
| API | `api/JobController.java` |
| Schema | `resources/db/migration/V1__init_schema.sql` |
