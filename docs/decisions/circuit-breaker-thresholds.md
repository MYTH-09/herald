# ADR 006 — Circuit breaker thresholds and provider failover

**Status:** Accepted (retrospective)  
**Milestone:** M4

## Context

Repeated calls to an unhealthy provider waste time and capacity; workers need a shared view of provider health.

## Alternatives considered

Always calling the primary adds repeated timeout cost. Per-worker breakers disagree across replicas. Failure-ratio thresholds can adapt to traffic but require minimum sample sizes and more tuning.

## Decision

Maintain shared Redis-backed breaker state with atomic Lua transitions. Open after five retryable failures/timeouts within ten seconds; cooldown five seconds; half-open probe lease five seconds; provider timeout three seconds. Route to the next provider on temporary failure, timeout or open circuit; stop on success or permanent error. Email and SMS have backups; push does not.

## Consequences and trade-offs

Shared state coordinates workers and reduces calls to unhealthy providers. Generation and probe tokens reject stale breaker updates. Absolute thresholds are sensitive to traffic volume and are engineering defaults, not production-tuned values. Probe lease expiry does not guarantee only one physical call. Failover after ambiguous acceptance can duplicate external effects. Redis availability affects routing.

## Validation

Test threshold transitions, probe coordination, primary outage, recovery, permanent failures and both providers unavailable.

## Related documentation

- [System architecture](../architecture.md)
- [Benchmarks](../benchmarks.md)
