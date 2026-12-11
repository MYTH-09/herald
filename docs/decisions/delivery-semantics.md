# ADR 005 — At-least-once processing and delivery semantics

**Status:** Accepted (retrospective)  
**Milestone:** M3–M4

## Context

A worker may crash after a provider accepts a notification but before local status is committed or the stream entry is acknowledged.

## Alternatives considered

Acknowledging before delivery risks losing work. Exactly-once external delivery cannot be established by a local transaction alone. At-least-once processing with idempotent effects is a practical design target.

## Decision

Claim notifications in PostgreSQL, persist attempt history and final status, and acknowledge after processing or scheduling a retry. Reclaim idle pending entries after the visibility timeout. Skip ineligible terminal notifications and use provider-specific idempotency.

## Consequences and trade-offs

Processing can repeat; successful delivery is not guaranteed for permanent failures or exhausted retries. Ambiguous provider outcomes and cross-provider failover can duplicate effects. No claim fencing prevents all stale-worker races. Redis loss and split database/queue operations leave recovery gaps. The 2,500-notification smoke chaos run observed zero lost or duplicate simulated effects; this is evidence for that run, not a universal guarantee.

## Validation

Reconcile requested IDs, database outcomes and simulated provider receipts after injected failures. Include ambiguous outcomes and hard persistence failures in future testing.

## Related documentation

- [System architecture](../architecture.md)
- [Benchmarks](../benchmarks.md)
