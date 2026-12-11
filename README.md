# Herald — Reliable Notification Service

An asynchronous notification backend built with **FastAPI, PostgreSQL and Redis Streams**, focused on reliability under failure and measurable performance.

Applications submit notification requests through a REST API without having to implement their own queues, retries, delivery tracking or provider failover. Herald persists accepted requests, processes them in background workers and exposes delivery status. Email, SMS and push providers are simulated; no real messages are sent.

## Results

### Reliability under failure

In a local chaos smoke test, Herald processed **2,500 unique notifications** and 125 repeated requests while injecting six faults: three worker crashes, a primary provider outage, a relay crash and a graceful Redis restart.

| Metric | Observed result |
|---|---:|
| Unique notifications accepted | 2,500 |
| Notifications delivered | 2,500 |
| Repeated requests returning original ID | 125 |
| Lost notifications | 0 |
| Duplicate simulated delivery effects | 0 |
| Unexpected dead notifications | 0 |
| Injected faults recovered | 6/6 |

These are observed results for a particular simulated workload, not a universal exactly-once guarantee. Run ID: `070752f3-8780-4384-8ea3-9429c2c5f9cf`. The harness supports repeatable fault injection and reconciliation.

### Performance

Four workers, 1 ms simulated provider latency, zero configured provider failures, 60-second constant-arrival-rate tests:

| Target rate | Accepted / delivered | API p95 | E2E p95 | Dropped iterations | Result |
|---:|---:|---:|---:|---:|---|
| 200/s | 12,001 / 12,001 | 5.79 ms | 248.99 ms | 0 | Pass |
| **250/s** | **15,001 / 15,001** | **13.60 ms** | **263.68 ms** | **0** | **Pass** |
| 300/s | 17,961 / 17,961 | 111.79 ms | 5,288.88 ms | 39 | Performance threshold failed |

All three runs had zero request errors and eventually drained. At 300/s, backlog accumulated and latency increased; dropped k6 iterations were not accepted notifications lost by Herald. API latency measures HTTP request completion; end-to-end latency measures creation to recorded delivery.

Highest passing tested rate: **250 notifications/sec** for 60 seconds on a single AMD Ryzen 5 5600H laptop with 7.1 GiB usable RAM and NVMe storage. The load generator and all services shared the same machine. This is not a production capacity guarantee or a long-duration soak test.

See [benchmark methodology and analysis](docs/benchmarks.md) and [saved benchmark evidence](docs/benchmark-evidence/).

## Features

- Transactional outbox for durable acceptance and asynchronous queue publication.
- Request idempotency using client-scoped keys, canonical request hashes and database uniqueness constraints.
- Redis Streams consumer groups, acknowledgments and pending-message recovery.
- Exponential backoff with full jitter, bounded retries and dead-letter handling.
- Provider routing and automatic failover for email and SMS; one push provider.
- Shared Redis-backed circuit breakers with coordinated half-open probes.
- Delivery attempt history, status queries and manual retry of dead notifications.
- Automated tests, fault injection, reconciliation and k6 load testing.

## Architecture

```mermaid
flowchart LR
    C[Client] --> A[FastAPI]
    A -->|Notification + outbox| P[(PostgreSQL)]
    P --> R[Outbox relay]
    R --> S[Redis Stream]
    S --> W[Worker pool]
    W --> F[Provider router]
    F --> B[Fake providers]
    F <--> CB[Redis circuit breakers]
    B --> D[Redis delivery receipts]
    W -->|Status and attempts| P
    W -->|Retry| Z[Redis delayed queue]
    Z --> Q[Retry scheduler]
    Q --> S
    S -->|Reclaim pending entries| W
```

PostgreSQL is the authoritative notification store. The API commits a notification and its outbox record together before returning HTTP 202. A relay publishes committed work to Redis; workers claim and process it independently. A reaper recovers abandoned pending entries, and a scheduler requeues due retries.

Read the [architecture documentation](docs/architecture.md) for the full lifecycle, schema, transaction boundaries and failure paths.

## Technology stack

| Layer | Technology |
|---|---|
| API | Python 3.12, FastAPI, Pydantic, Uvicorn |
| Persistence | PostgreSQL 16, async SQLAlchemy, asyncpg, Alembic |
| Queue and coordination | Redis 7, Redis Streams, sorted sets, Lua |
| Background processing | asyncio workers, relay and scheduler |
| Quality and testing | pytest, pytest-asyncio, Ruff, k6 |
| Infrastructure | Docker Compose, GitHub Actions |

## Quick start

Prerequisites: Python 3.12, Docker with Compose, Git and curl. Run from the repository root after cloning it. This setup is for local development only. Stop other Herald Compose environments first if they occupy ports 5432, 6379 or 8000; do not delete their volumes.

```bash
python3.12 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

export DATABASE_URL='postgresql+asyncpg://myapp_user:myapp_password@localhost:5432/myapp_db'
export REDIS_URL='redis://localhost:6379/0'

docker compose up -d --wait postgres redis
python -m alembic upgrade head
docker compose up -d --build --scale worker=4 api worker relay scheduler
```

Check startup (retry the health request after a few seconds if the API is still starting):

```bash
docker compose ps
curl -f http://localhost:8000/healthz
```

Interactive OpenAPI documentation: http://localhost:8000/docs

Stop services while preserving data:

```bash
docker compose down
```

The development credentials above are local placeholders, not production secrets. Do not expose this unauthenticated stack publicly.

## API usage

### Submit a notification

```bash
curl -i -X POST http://localhost:8000/v1/notifications \
  -H 'Content-Type: application/json' \
  -H 'X-Client-Id: demo-app' \
  -H 'Idempotency-Key: order-123-confirmation' \
  -d '{"user_id":"user-123","channel":"email","payload":{"to":"user@example.com","subject":"Order confirmed","body":"Your order is confirmed."}}'
```

A new request returns HTTP 202 with its notification ID. Repeat the same command to receive HTTP 200 with the original ID. Reuse the same client and key with a different payload to receive HTTP 409. Acceptance does not mean delivery has completed.

### Query delivery status

Replace `NOTIFICATION_ID` with the returned UUID:

```bash
curl http://localhost:8000/v1/notifications/NOTIFICATION_ID
```

The response includes status, attempt count, delivery timestamp and delivery attempt history. Statuses: `accepted`, `queued`, `sending`, `retrying`, `delivered`, `dead`.

### Other endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | API liveness |
| GET | `/v1/dead-letters?limit=20&offset=0` | List dead notifications |
| POST | `/v1/notifications/{id}/retry` | Reactivate a dead notification |
| GET | `/debug/providers` | Inspect provider circuit breaker state |

`X-Client-Id` scopes idempotency; it is not authentication. The debug and manual retry endpoints are intended for trusted local use.

## Reliability and delivery semantics

| Failure scenario | Mechanism |
|---|---|
| Repeated API request | Unique client/key constraint and request hash |
| Redis unavailable during acceptance | Committed outbox preserves publication intent |
| Relay crashes before marking publication | Unpublished outbox can be processed again |
| Worker crashes before acknowledgment | Pending entry reclaimed after visibility timeout |
| Temporary provider failure | Failover where available, then bounded jittered retries |
| Repeated provider failures | Shared circuit breaker limits calls |
| Permanent error or exhausted attempts | Dead status and manual retry operation |

Herald is designed for at-least-once processing with idempotent simulated delivery effects where supported. It does **not** guarantee exactly-once delivery, unconditional eventual delivery or zero loss under every failure mode. Independent providers can produce duplicate effects after ambiguous outcomes. Redis persistence and the outbox reduce failure risks but do not cover every possible data-loss window.

## Testing and benchmarking

Run static checks and non-integration tests from the activated virtual environment:

```bash
ruff check .
ruff format --check .
python -m pytest -v -m 'not integration'
```

With an isolated local stack running and migrations applied, run integration tests:

```bash
python -m pytest -v -m integration
```

Integration tests can mutate database and Redis state. Use disposable test data, not a shared or production environment.

### Chaos test

```bash
python chaos/run.py --profile ci --requests 1000 --workers 4 --concurrency 30 --drain-timeout 300
```

The harness creates a disposable `herald-chaos` Compose environment, injects faults, waits for drainage and reconciles database records against simulated provider receipts. Results are written to `chaos/results/`.

### Load test

Install k6 separately and ensure it is on PATH. Run a small benchmark suite:

```bash
python loadtest/benchmark.py --profile smoke --workers 4
```

The load harness writes reports, k6 summaries and backlog samples to `loadtest/results/`. The full profile is intentionally demanding; see the benchmark documentation before running it.

**Warning:** the chaos and benchmark harnesses reset their disposable Compose environments and delete their volumes. They may stop other Herald environments to free shared ports. Inspect Compose volume configuration before running; never point them at important data.

## Repository structure

```text
app/
  api/          REST endpoints and schemas
  core/         Configuration, database models and hashing
  providers/    Routing, fake providers and circuit breakers
  relay/        Transactional outbox publisher
  scheduler/    Delayed retry processing
  worker/       Delivery, backoff and pending-message recovery
alembic/        Database migrations
chaos/          Fault injection and reconciliation
loadtest/       k6 workload, benchmark and resource analysis
tests/          Unit and integration tests
docs/           Architecture, decisions and benchmark evidence
.github/        CI workflows
```

## Engineering decisions

- [Transactional outbox](docs/decisions/transactional-outbox.md)
- [Redis Streams](docs/decisions/redis-streams.md)
- [Idempotency](docs/decisions/idempotency.md)
- [Retry strategy](docs/decisions/retry-strategy.md)
- [Delivery semantics](docs/decisions/delivery-semantics.md)
- [Circuit breaker thresholds](docs/decisions/circuit-breaker-thresholds.md)

## Limitations and future work

- Simulated providers only; provider receipt records are not real external delivery confirmations.
- No claim fencing or automatic reconciliation of previously published outbox entries lost from Redis. Stale-worker races and abrupt Redis persistence loss remain possible.
- No authentication, authorization or production rate limiting. The current API is not suitable for public exposure.
- Priority and scheduling fields exist, but priority processing and user-defined scheduling are deferred. Templates, preferences and dedicated observability are also deferred.
- Benchmarks use a single machine and short test durations. Original worker-scaling raw artifacts are unavailable; recorded results are preserved with that limitation.
- Future work: improve recovery and fencing, integrate real providers, secure the API, reduce transaction overhead, and validate scaling with isolated infrastructure and longer tests.

Herald is a learning and portfolio project demonstrating practical reliability engineering and its trade-offs.
