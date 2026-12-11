# ADR 001 — Transactional outbox

**Status:** Accepted (retrospective)  
**Milestone:** M2

## Context

Accepting a notification requires durable database state and asynchronous publication. PostgreSQL and Redis do not share a transaction.

## Alternatives considered

Direct dual writes are simple but can leave committed notifications unpublished or publish work before its database transaction commits. Distributed transactions add complexity and are not supported by this stack.

## Decision

Insert the notification and outbox row in one PostgreSQL transaction. A separate relay selects unpublished rows with FOR UPDATE SKIP LOCKED, publishes IDs to Redis Streams and records publication. Use a partial index on unpublished rows.

## Consequences and trade-offs

Acceptance does not depend on Redis availability. Publication can be retried after a relay failure. A crash after XADD but before commit can produce duplicate stream entries; consumers must tolerate them. Locks are held during Redis calls. Published entries lost in a Redis failure are not automatically reconciled.

## Validation

Stop Redis during acceptance; restore it and verify eventual publication. Exercise relay crashes and duplicate publication.

## Related documentation

- [System architecture](../architecture.md)
- [Benchmarks](../benchmarks.md)
