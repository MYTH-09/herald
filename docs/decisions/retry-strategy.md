# ADR 004 — Exponential backoff with full jitter

**Status:** Accepted (retrospective)  
**Milestone:** M3

## Context

Temporary provider failures should be retried without creating synchronized retry storms or infinite retry loops.

## Alternatives considered

Immediate retries amplify outages. Fixed delays can synchronize workers. Exponential backoff without jitter still permits synchronized retry bursts.

## Decision

For retryable failures use a random delay uniformly distributed between zero and min(30, 1 × 2^attempt) seconds, with one-based claim attempt numbers. Stop after five claims; permanent failures terminate immediately. Store due times in a Redis sorted set; scheduler atomically requeues and removes due entries using Lua.

## Consequences and trade-offs

Retry load is spread over time; jitter means individual delays need not increase monotonically. With five claims, ordinary retry delays are bounded by 2, 4, 8 and 16 seconds. Redis is required for retry scheduling. A claim can try multiple providers; open circuits can consume the retry budget. Manual retry resets the counter but retains history.

## Validation

Test backoff bounds, classification, scheduler atomicity, retry exhaustion and manual retry.

## Related documentation

- [System architecture](../architecture.md)
- [Benchmarks](../benchmarks.md)
