# ADR 002 — Redis Streams as the message queue

**Status:** Accepted (retrospective)  
**Milestone:** M1–M3

## Context

Workers need shared asynchronous work distribution, acknowledgments and recovery of abandoned work.

## Alternatives considered

Redis Pub/Sub does not retain messages for disconnected consumers. Redis Lists require additional processing-list and recovery logic. RabbitMQ and Kafka are viable alternatives but introduce additional infrastructure and learning scope.

## Decision

Use Redis Streams with a consumer group, XREADGROUP for new work, XACK after processing and XAUTOCLAIM for idle pending entries. Use a separate sorted set for delayed retries. Enable Redis AOF persistence.

## Consequences and trade-offs

Consumer groups support multiple workers and pending-entry recovery. Redis remains a durability dependency; AOF does not eliminate data loss. Stream retention and cleanup need further design. Visibility timeout is not proof that a worker has died.

## Validation

Exercise multiple workers, pending-entry reclamation and Redis restart in the isolated chaos environment.

## Related documentation

- [System architecture](../architecture.md)
- [Benchmarks](../benchmarks.md)
