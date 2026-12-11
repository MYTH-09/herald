import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean


def summarize(values):
    values = [value for value in values if value is not None]

    if not values:
        return None

    return {
        "average": round(mean(values), 2),
        "minimum": round(min(values), 2),
        "maximum": round(max(values), 2),
    }


def counter_rate(samples, section, key):
    valid = [
        sample
        for sample in samples
        if isinstance(sample.get(section), dict)
        and isinstance(
            sample[section].get(key),
            (int, float),
        )
    ]

    if len(valid) < 2:
        return None

    first = valid[0]
    last = valid[-1]

    elapsed = last["epoch_seconds"] - first["epoch_seconds"]

    delta = last[section][key] - first[section][key]

    if elapsed <= 0 or delta < 0:
        return None

    return round(delta / elapsed, 2)


def analyse(samples):
    container_cpu = defaultdict(list)

    host_cpu = []
    host_iowait = []
    available_memory = []

    postgres_connections = []
    redis_ops = []
    redis_lag = []

    wait_events = Counter()

    for sample in samples:
        docker = sample.get("docker", [])

        if isinstance(docker, list):
            for container in docker:
                name = container["Name"]

                cpu = float(container["CPUPerc"].rstrip("%"))

                container_cpu[name].append(cpu)

        host = sample.get("host", {})

        host_cpu.append(host.get("cpu_percent"))

        host_iowait.append(host.get("iowait_percent"))

        available_memory.append(host.get("available_memory_mb"))

        postgres = sample.get("postgres", {})

        postgres_connections.append(postgres.get("connections"))

        waits = sample.get("postgres_waits", [])

        if isinstance(waits, list):
            for wait in waits:
                if wait["state"] != "active":
                    continue

                event_type = wait["wait_event_type"]

                event = f"{event_type}:{wait['wait_event']}"

                wait_events[event] += wait["connections"]

        redis = sample.get("redis", {})

        redis_ops.append(redis.get("instantaneous_ops_per_sec"))

        for group in redis.get("consumer_groups", []):
            if group.get("name") == "herald:workers":
                redis_lag.append(group.get("lag"))

    return {
        "samples": len(samples),
        "host_cpu_percent": summarize(host_cpu),
        "host_iowait_percent": summarize(host_iowait),
        "available_memory_mb": summarize(available_memory),
        "container_cpu_percent": {name: summarize(values) for name, values in container_cpu.items()},
        "postgres_connections": summarize(postgres_connections),
        "postgres_commits_per_second": counter_rate(
            samples,
            "postgres",
            "committed_transactions",
        ),
        "postgres_active_wait_observations": dict(wait_events.most_common()),
        "redis_operations_per_second": summarize(redis_ops),
        "redis_consumer_group_lag": summarize(redis_lag),
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "file",
        type=Path,
    )

    parser.add_argument(
        "--summary",
        type=Path,
        help="Optional k6 summary for workload alignment",
    )

    args = parser.parse_args()

    samples = [json.loads(line) for line in args.file.read_text().splitlines() if line.strip()]

    if args.summary:
        summary = json.loads(args.summary.read_text())

        metrics = summary["metrics"]

        start = metrics["workload_started_epoch_ms"]["values"]["min"] / 1000

        end = metrics["request_completed_epoch_ms"]["values"]["max"] / 1000

        samples = [sample for sample in samples if start <= sample["epoch_seconds"] <= end]

    if not samples:
        raise SystemExit("No monitoring samples")

    result = analyse(samples)

    print(json.dumps(result, indent=2))

    output = args.file.with_name(args.file.stem + "-summary.json")

    output.write_text(json.dumps(result, indent=2))

    print(f"\nSummary saved to: {output}")


if __name__ == "__main__":
    main()
