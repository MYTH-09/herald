# Worker Scaling Benchmark — Recorded Results

## Original Experiment

- Suite ID: `suite-cfad1d87-d7b3-4020-834a-fc72537205f0`
- Worker configurations: 1, 2 and 4
- Target workload stages: 100, 500 and 1,000 requests/sec
- Simulated provider latency: 1 ms
- Provider failure rate: 0%

## Recorded Results

| Metric | 1 Worker | 2 Workers | 4 Workers |
|---|---:|---:|---:|
| Total accepted | 73,189 | 67,638 | 56,868 |
| Dropped iterations | 41,410 | 46,961 | 57,731 |
| Request error rate | 0% | 0% | 0% |
| API p95 (ms) | 2,289.19 | 2,521.61 | 3,000.30 |
| E2E p95 (s) | 375.31 | 114.79 | 20.61 |
| Drain time (s) | 390.79 | 117.50 | 10.44 |
| Highest passing staged rate | 100/s | 100/s | 100/s |
| Completely drained | Yes | Yes | Yes |

## Original Run Identifiers

- 1 worker: `loadtest-fc8e7f36-f93d-4938-b22b-81ae6c13b9e1`
- 2 workers: `loadtest-47315116-52f4-4ebc-9db0-cb8dc5b496a6`
- 4 workers: `loadtest-b54a980c-949e-4a85-bb3b-1d4ddaf129ef`

## Observations

Increasing the number of workers substantially reduced end-to-end delivery latency and backlog drainage time.

However, the actual request volumes differed between configurations under overload. Consequently, these measurements do not establish linear scaling efficiency.

## Evidence Availability

These results were transcribed from the previously recorded benchmark comparison output.

The original machine-generated reports, comparison files and raw samples are no longer available in the local results directory. This document preserves the historical measurements but is not a replacement for the original raw evidence.