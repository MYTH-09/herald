# Herald — System Architecture

## 1. Overview

Herald is an asynchronous notification service that accepts requests from other applications and processes simulated email, SMS and push deliveries. Its primary objective is reliability under failure rather than notification UI or CRUD functionality.

The implemented scope includes transactional outbox, API idempotency, asynchronous workers, retries with exponential backoff and jitter, dead-letter handling, pending-message recovery, provider routing, circuit breaking and failover. Priority-based processing, user-defined scheduling, preferences, rate limiting and a dedicated observability stack are deferred.

## 2. System architecture

```mermaid
flowchart TD
    C[Client application] -->|HTTP| A[FastAPI]
    A -->|Atomic acceptance transaction| P[(PostgreSQL)]
    A -->|202 Accepted| C
    P -->|Unpublished outbox rows| R[Outbox relay]
    R -->|Mark queued and published| P
    R -->|XADD| S
    subgraph Redis
        S[Notification stream]
        Z[Delayed retry sorted set]
        CB[Circuit breaker state]
        DR[Simulated delivery receipts]
    end
    subgraph Worker pool
        W[Notification worker]
        E[Reaper inside worker]
        PR[Provider router]
        E --> W
        W --> PR
    end
    S -->|XREADGROUP| W
    S -->|XAUTOCLAIM| E
    PR <-->|Permission and outcome| CB
    PR --> F1[Primary fake provider]
    PR -->|Failover where configured| F2[Secondary fake provider]
    F1 --> DR
    F2 --> DR
    W -->|Claim and persist outcomes| P
    W -->|Schedule retry| Z
    Z --> Q[Retry scheduler]
    Q -->|Atomic requeue| S
    W -->|XACK| S
```

PostgreSQL is the authoritative store for notification state, publication intent and delivery history. Redis coordinates ready work, delayed retries, provider health and simulated delivery effects. The API accepts work without waiting for an external delivery.

### Component responsibilities

| Component | Responsibility |
|---|---|
| FastAPI | Validate requests, enforce request idempotency, expose status and dead-letter operations |
| PostgreSQL | Persist notifications, outbox records and delivery attempts |
| Outbox relay | Publish committed outbox records to Redis Streams |
| Redis Streams | Distribute ready work using consumer groups and acknowledgments |
| Worker pool | Claim notifications, invoke provider routing and persist results |
| Reaper | Reclaim pending stream entries after the visibility timeout |
| Retry scheduler | Move due retries from the delayed sorted set back to the stream |
| Provider router | Try configured providers in order and classify outcomes |
| Circuit breaker | Limit calls to unhealthy providers and coordinate recovery probes |
| Fake providers | Simulate latency, failure and provider-specific idempotent effects |

### Deployment topology

Docker Compose runs PostgreSQL, Redis, API, worker, relay and scheduler services. Workers can be scaled independently. PostgreSQL and Redis use named volumes; Redis has append-only persistence enabled. The API depends on healthy PostgreSQL, while the worker and relay depend on both PostgreSQL and Redis. The scheduler depends on Redis. The current setup is intended for local development and testing, not unrestricted public access.

## 3. Notification delivery sequence

```mermaid
sequenceDiagram
    participant C as Client
    participant A as FastAPI
    participant P as PostgreSQL
    participant R as Outbox relay
    participant S as Redis
    participant W as Worker
    participant F as Fake provider
    C->>A: POST /v1/notifications
    A->>A: Validate and hash request
    A->>P: Begin transaction
    A->>P: Insert notification (accepted)
    A->>P: Insert outbox record
    A->>P: Commit
    A-->>C: 202 Accepted and notification ID
    R->>P: Lock unpublished outbox rows
    R->>P: Set notification queued
    R->>S: XADD notification ID
    R->>P: Mark outbox published and commit
    W->>S: XREADGROUP
    S-->>W: Notification ID
    W->>P: Lock and claim notification
    W->>P: Set sending and increment attempts, commit
    W->>S: Check circuit breaker
    W->>F: Send with notification UUID
    F->>S: Record idempotent simulated effect
    F-->>W: Success
    W->>S: Record breaker outcome
    W->>P: Insert delivery attempt
    W->>P: Set delivered and commit
    W->>S: XACK
    C->>A: GET /v1/notifications/{id}
    A->>P: Read notification and attempts
    A-->>C: Status and delivery history
```

### Acceptance and idempotency

The API inserts the notification and outbox row in one PostgreSQL transaction. The unique constraint on `(client_id, idempotency_key)` prevents concurrent duplicate requests from creating separate notifications. A canonical request hash distinguishes a repeated request (200 with the original ID) from conflicting reuse of a key (409). A newly accepted request returns 202 after commit, not after delivery.

### Publication and processing

The relay selects unpublished rows using row locks with `SKIP LOCKED`, updates notification state, publishes to Redis and records publication. The worker locks the notification before claiming it, checks its state and increments the attempt counter. Provider attempt records and final notification status are persisted separately. The stream entry is acknowledged after the processing outcome is recorded and any required retry is scheduled.

The database and Redis operations are not a single distributed transaction. Publication can repeat after a relay crash; the worker state checks and provider-specific idempotency reduce repeated effects but do not eliminate all failure windows.

## 4. Notification lifecycle

```mermaid
stateDiagram-v2
    [*] --> accepted: API commits
    accepted --> queued: Relay publishes
    queued --> sending: Worker claims
    sending --> delivered: Provider succeeds
    sending --> retrying: Retryable failure with budget remaining
    sending --> dead: Permanent failure or exhausted budget
    retrying --> sending: Retry becomes due
    sending --> sending: Eligible pending entry reclaimed
    sending --> dead: Reclaim finds exhausted budget
    queued --> dead: Claim finds exhausted budget
    retrying --> dead: Claim finds exhausted budget
    dead --> accepted: Manual retry
    delivered --> [*]
```

| Status | Meaning |
|---|---|
| `accepted` | Persisted, awaiting publication |
| `queued` | Published to the notification stream |
| `sending` | Claimed by a worker |
| `retrying` | Awaiting another delivery attempt |
| `delivered` | Provider reported success and status was persisted |
| `dead` | Permanent failure or exhausted retry budget |

The dead-letter queue is a logical view of notifications with `status = 'dead'`, not a separate table. Manual retry resets the attempt counter, preserves historical delivery attempts and creates a new outbox record for the same notification UUID.

## 5. Database schema

```mermaid
erDiagram
    NOTIFICATIONS ||--o{ DELIVERY_ATTEMPTS : has
    NOTIFICATIONS ||--o{ OUTBOX : generates
    NOTIFICATIONS {
        uuid id PK
        text client_id
        text idempotency_key
        text request_hash
        text user_id
        text channel
        text priority
        text template
        jsonb payload
        text status
        integer attempts
        timestamptz scheduled_at
        timestamptz created_at
        timestamptz delivered_at
    }
    DELIVERY_ATTEMPTS {
        bigint id PK
        uuid notification_id FK
        integer attempt_no
        text provider
        text outcome
        text error
        integer latency_ms
        timestamptz created_at
    }
    OUTBOX {
        bigint id PK
        uuid notification_id FK
        timestamptz published_at
    }
```

| Table | Purpose |
|---|---|
| `notifications` | Current state, request payload and idempotency information |
| `delivery_attempts` | History of provider outcomes, errors and latency |
| `outbox` | Durable publication intent |

### Constraints and indexes

- Each table has a primary key. Both child tables reference `notifications.id` through non-null foreign keys.
- `UNIQUE(client_id, idempotency_key)` is a composite uniqueness constraint, not two independent unique constraints.
- Notification `template`, `scheduled_at` and `delivered_at` are nullable. Delivery attempt `error` and `latency_ms` are nullable. Outbox `published_at` is nullable.
- Notification priority defaults to `normal`, attempts defaults to zero, and creation timestamps default to the database current time.
- The outbox partial index helps locate unpublished records without indexing already-published rows:

```sql
CREATE INDEX outbox_unpublished
ON outbox (id)
WHERE published_at IS NULL;
```

A notification may have multiple outbox records following manual retries. Multiple provider calls within one worker claim share an attempt number; the attempt number can also repeat across manual retry cycles.

## 6. Failure handling and recovery

```mermaid
flowchart TD
    A[Claim notification] --> B{Eligible and budget remaining?}
    B -->|Not eligible| ACK[Acknowledge stream entry]
    B -->|Exhausted| DEAD[Mark dead]
    B -->|Yes| P[Select next configured provider]
    P --> C{Circuit breaker permits call?}
    C -->|No| SK[Record circuit open outcome]
    C -->|Yes| F[Call provider with timeout]
    F --> O[Record breaker outcome and delivery attempt]
    O --> D{Provider outcome}
    D -->|Success| OK[Mark delivered]
    D -->|Permanent error| DEAD
    D -->|Retryable error or timeout| N{More providers?}
    SK --> N
    N -->|Yes| P
    N -->|No| R{Retry budget remaining?}
    R -->|No| DEAD
    R -->|Yes| T[Mark retrying]
    T --> J[Calculate exponential backoff with jitter]
    J --> Z[Add to delayed sorted set]
    Z --> ACK
    Z --> Q[Scheduler requeues due retry]
    Q --> A
    OK --> ACK
    DEAD --> ACK
    A -.->|Crash before ACK| PE[Pending stream entry]
    PE --> V[Visibility timeout expires]
    V --> X[Reaper reclaims entry]
    X --> A
```

### Retry policy

Temporary errors, timeouts and unavailable circuits can lead to retries. Permanent errors stop processing. A worker claim consumes one attempt regardless of how many providers are considered. With full jitter, the delay is sampled uniformly between zero and the capped exponential delay (`min(cap, base * 2**attempt)`). The scheduler atomically adds a due retry to the stream and removes it from the delayed sorted set using Lua.

### Crash recovery

Unacknowledged stream entries remain pending. The reaper uses `XAUTOCLAIM` to reclaim entries idle beyond the visibility timeout. A reclaimed entry is checked against PostgreSQL state before processing. The visibility timeout is a heuristic, not proof that the original worker has stopped.

### Circuit breaker and failover

Each provider has shared breaker state in Redis. Recent retryable failures and timeouts contribute to opening the breaker. After cooldown, one valid half-open probe reservation is allowed. A healthy probe closes the breaker; a failed probe reopens it. The router skips open circuits and tries the next configured provider when appropriate. Permanent recipient errors stop routing rather than triggering failover.

Email and SMS have two providers each. Push has one provider, so it supports retry and circuit breaking but has no backup provider.

## 7. Configuration

### Reliability settings

| Parameter | Value |
|---|---:|
| Maximum attempts | 5 |
| Retry base delay | 1 second |
| Retry delay cap | 30 seconds |
| Provider timeout | 3 seconds |
| Visibility timeout | 30 seconds |
| Reaper polling interval | 2 seconds |
| Reaper batch size | 1 |
| Circuit breaker failure threshold | 5 |
| Circuit breaker failure window | 10 seconds |
| Circuit breaker cooldown | 5 seconds |
| Half-open probe timeout | 5 seconds |

### Background processing

| Parameter | Value |
|---|---:|
| Outbox batch size | 100 |
| Outbox idle polling interval | 200 ms |
| Outbox error interval | 1 second |
| Scheduler batch size | 100 |
| Scheduler polling interval | 200 ms |
| Scheduler error interval | 1 second |

### Simulated providers

| Channel | Provider | Default latency |
|---|---|---:|
| Email | `email_primary` | 100 ms |
| Email | `email_secondary` | 150 ms |
| SMS | `sms_primary` | 200 ms |
| SMS | `sms_secondary` | 250 ms |
| Push | `push_primary` | 50 ms |

All configured providers default to zero failure rate. Benchmark experiments override provider latency to 1 ms; this is not the default configuration.

### Redis structures

| Key | Type | Purpose |
|---|---|---|
| `herald:notifications` | Stream | Ready notification IDs |
| `herald:workers` | Consumer group | Work distribution and pending entries |
| `herald:delayed` | Sorted set | Due timestamps for retries |
| `herald:provider:successful_sends` | Hash | Aggregate simulated delivery effects |
| `herald:provider:{name}:received_keys` | Hash | Provider-specific deduplication |
| `herald:provider:{name}:config` | Hash | Runtime provider configuration |
| `herald:provider:{name}:breaker` | Hash | Circuit breaker state |
| `herald:provider:{name}:breaker:failures` | Sorted set | Recent provider failures |
| `herald:provider:{name}:calls` | String counter | Simulated provider call count |

## 8. Architectural limitations and guarantees

Herald is designed around at-least-once processing with idempotent effects where supported, not unconditional exactly-once delivery or guaranteed eventual delivery.

- Provider-specific deduplication is simulated in Redis. It is not an atomic transaction with a real external delivery service. Independent providers may both deliver after an ambiguous timeout or crash.
- Redis append-only persistence reduces data-loss risk but does not eliminate it. A previously published outbox record is not automatically replayed if its Redis entry is lost.
- Worker recovery does not implement claim fencing. A slow worker may overlap with a reclaiming worker, and stale writes remain possible.
- A crash between provider success and final status persistence can cause another attempt or an incorrect terminal status if the retry budget is exhausted.
- Priority and scheduled-at fields exist, but priority queues and user-defined scheduled delivery are deferred. Delayed retries are implemented.
- Authentication, authorization, rate limiting and production security controls are not implemented. Client IDs are not authenticated identities.
- The current service uses simulated providers only. It does not send actual email, SMS or push notifications.
- Performance results come from a single laptop and short workloads. The highest tested sustainable rate was 250 notifications per second with four workers during a 60-second experiment, with API p95 of 13.60 ms and end-to-end p95 of 263.68 ms. This is not a production capacity guarantee.

See [Performance benchmarks](benchmarks.md) for the environment, measurements and evidence limitations.

## 9. Source map

| Path | Responsibility |
|---|---|
| `app/api/` | HTTP endpoints and schemas |
| `app/core/` | Configuration, models, database and Redis clients, request hashing |
| `app/relay/main.py` | Outbox publication |
| `app/worker/` | Claims, processing, backoff, classification and recovery |
| `app/scheduler/main.py` | Delayed retry publication |
| `app/providers/` | Provider interface, simulation, routing and circuit breakers |
| `alembic/` | Database migrations |
| `tests/` | Unit and integration tests |
| `chaos/` | Failure injection and reconciliation |
| `loadtest/` | Performance experiments and resource monitoring |
| `docker-compose.yaml` | Local service topology |
