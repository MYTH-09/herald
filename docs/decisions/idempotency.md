# ADR 003 — API and provider idempotency

**Status:** Accepted (retrospective)  
**Milestone:** M2–M3

## Context

Clients may retry requests after a timeout and workers may repeat provider calls after a crash. These are distinct duplicate risks.

## Alternatives considered

Checking for an existing row before insertion alone is race-prone. Deduplicating only at the API cannot prevent repeated worker effects. A global key would unnecessarily couple clients.

## Decision

Enforce UNIQUE(client_id, idempotency_key) in PostgreSQL. Hash canonical request content; return the original ID for matching requests and 409 for conflicting reuse. Pass the notification UUID to the simulated provider, which records provider-specific receipts using atomic Redis operations.

## Consequences and trade-offs

Concurrent API requests cannot create multiple notifications for the same scoped key. Same-provider simulated effects are deduplicated while receipts survive. Independent providers do not share a deduplication domain. Client IDs are not authenticated identities. Receipt persistence and retention require further work.

## Validation

Test concurrent duplicates, conflicting payloads, different client IDs and repeated provider calls.

## Related documentation

- [System architecture](../architecture.md)
- [Benchmarks](../benchmarks.md)
