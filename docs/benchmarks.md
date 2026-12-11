# Herald — Performance Benchmark Report

## 1. Objective

Evaluate Herald's throughput, API latency, end-to-end delivery latency, worker scalability and behavior under overload using reproducible local benchmarks.

## 2. Test Environment

All application services, infrastructure components and the k6 load generator run on a single laptop. No dedicated servers or cloud infrastructure were used.

### Hardware

| Component | Specification |
|---|---|
| Processor | AMD Ryzen 5 5600H |
| Architecture | x86-64 |
| Physical cores | 6 |
| Logical processors | 12 |
| Maximum CPU frequency | 4.28 GHz |
| L3 cache | 16 MiB |
| Usable memory | 7.1 GiB |
| Swap capacity | 2.2 GiB |
| Storage | 256 GB NVMe SSD (238.5 GiB) |
| SSD model | UMIS RPJTJ256MEE1OWX |

### Software

| Component | Version |
|---|---|
| Operating system | Ubuntu 24.04.5 LTS |
| Linux kernel | 6.8.0-138-generic |
| Python | 3.12.3 |
| Docker | 29.6.2 |
| Docker Compose | 5.1.1 |
| PostgreSQL | 16.16 |
| Redis | 7.4.12 |
| k6 | 2.4.0 |

### Environment Limitations

All components share the same CPU, memory and storage resources. Consequently, the measured throughput reflects the capacity of this particular local deployment rather than the maximum theoretical capacity of Herald.

The operating system and other background applications also consume system resources. Dedicated infrastructure could produce different performance results.

### Hardware

- Processor: AMD Ryzen 5 5600H
- CPU: 6 physical cores, 12 logical processors
- Memory: 8 GB DDR4
- Storage: SATA III SSD
- Operating system: Ubuntu 24.04 LTS

### Software

- Python 3.12.3
- FastAPI and Uvicorn
- PostgreSQL 16
- Redis 7
- Docker Compose
- k6

## 3. Benchmark Configuration

- API processes: 1
- Notification workers: 1, 2 and 4
- Outbox relay instances: 1
- Scheduler instances: 1
- Simulated provider latency: 1 ms
- Simulated provider failure rate: 0%
- Outbox batch size: 100
- Outbox idle polling interval: 200 ms
- Resource monitoring interval: 5 seconds

Each experiment uses an isolated Docker Compose benchmark environment.

## 4. Worker Scaling

Staged workloads targeting 100, 500 and 1,000 requests per second were executed with one, two and four workers.

| Workers | Highest passing staged rate | E2E p95 across full workload | Drain time |
|---|---:|---:|---:|
| 1 | 100 req/s | 375.31 s | 390.79 s |
| 2 | 100 req/s | 114.79 s | 117.50 s |
| 4 | 100 req/s | 20.61 s | 10.44 s |

Increasing the worker count substantially reduced delivery backlog and drainage duration.

However, the overloaded stages generated different actual request volumes across configurations. Therefore, these results should not be interpreted as a controlled measurement of linear scaling efficiency.

## 5. Focused Throughput Experiments

Independent 60-second constant-rate workloads were executed with four workers.

| Metric | 200 req/s | 250 req/s | 300 req/s |
|---|---:|---:|---:|
| Accepted | 12,001 | 15,001 | 17,961 |
| Delivered | 12,001 | 15,001 | 17,961 |
| API p50 (ms) | 3.43 | 3.69 | 6.17 |
| API p95 (ms) | 5.79 | 13.60 | 111.79 |
| API p99 (ms) | 14.66 | 123.10 | 253.99 |
| E2E p95 (ms) | 248.99 | 263.68 | 5,288.88 |
| Error rate | 0% | 0% | 0% |
| Dropped iterations | 0 | 0 | 39 |
| Drain time (s) | 0.175 | 0.181 | 6.537 |
| Sustainable | Yes | Yes | No |

The highest tested sustainable throughput was 250 notifications per second.

At 300 requests per second, API latency exceeded the defined performance threshold and the delivery backlog grew to 1,351 unfinished notifications. All accepted notifications eventually reached delivered status.

## 6. Resource Utilization

| Metric | 200 req/s | 250 req/s | 300 req/s |
|---|---:|---:|---:|
| Host average CPU | 30.22% | 38.31% | 47.50% |
| API average CPU | 54.83% | 63.18% | 86.10% |
| PostgreSQL average CPU | 37.86% | 54.66% | 70.01% |
| Relay average CPU | 23.45% | 37.90% | 66.60% |
| Redis average CPU | 10.44% | 12.87% | 15.88% |
| Host average I/O wait | 1.66% | 1.92% | 3.20% |
| PostgreSQL commits/sec | 820.84 | 1,060.22 | 1,286.89 |
| Maximum sampled stream lag | 42 | 52 | 1,280 |

## 7. Bottleneck Analysis

At 300 requests per second, the single API process reached approximately 99% sampled CPU utilization, indicating pressure on its processing capacity.

The delivery pipeline also fell behind incoming traffic. PostgreSQL exhibited increased WAL synchronization and transaction-lock wait observations, suggesting that database transaction overhead contributed to worker-side performance degradation.

The unpublished outbox remained bounded, while Redis consumer group lag increased significantly. This indicates that the delivery-side bottleneck was downstream of the relay.

These observations identify likely limiting components but do not establish a definitive root cause.

## 8. Scaling Strategy

To increase throughput:

1. Distribute API processing across multiple processes or replicas.
2. Introduce bounded asynchronous concurrency within workers.
3. Reduce unnecessary database round trips.
4. Batch suitable database operations while preserving correctness.
5. Separate application services, infrastructure and load generators onto dedicated machines.
6. Introduce workload partitioning when required at larger scale.

Each optimization should be evaluated independently through repeatable benchmarks.

## 9. Limitations

- All services and the load generator share a single laptop.
- Providers are simulated rather than real external notification providers.
- Focused experiments lasted 60 seconds each.
- Resource monitoring is sampled and introduces additional overhead.
- The exact maximum sustainable throughput was not established.
- No extended soak test was performed.
- Aggregate delivery counts do not independently establish duplicate-free delivery.
- The results should not be interpreted as production capacity guarantees.

## 10. Benchmark Evidence

The following run identifiers correspond to the focused experiments:

| Target rate | Run ID |
|---|---|
| 200 req/s | loadtest-d2759163-ef99-46ec-9641-47bafc391e25 |
| 250 req/s | loadtest-afc04725-069c-4bd2-8806-0b5a6a5458a6 |
| 300 req/s | loadtest-8fb7316f-4940-4a77-b3a8-4e18a09fee5d |

The worker-scaling benchmark suite is:

`suite-cfad1d87-d7b3-4020-834a-fc72537205f0`

Raw benchmark reports, k6 summaries, backlog samples, resource measurements and comparison charts are generated under `loadtest/results/`.