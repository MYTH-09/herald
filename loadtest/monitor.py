import argparse
import json
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "loadtest" / "results"

PROJECT = "herald-loadtest"

COMPOSE = [
    "docker",
    "compose",
    "-p",
    PROJECT,
]


def command(*args, input_text=None):
    result = subprocess.run(
        args,
        input=input_text,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=15,
        check=True,
    )

    return result.stdout.strip()


# -----------------------------------
# Docker statistics
# -----------------------------------


def get_docker_stats():
    containers = command(
        *COMPOSE,
        "ps",
        "-q",
    ).splitlines()

    if not containers:
        return []

    output = command(
        "docker",
        "stats",
        "--no-stream",
        "--format",
        "{{json .}}",
        *containers,
    )

    return [json.loads(line) for line in output.splitlines() if line.strip()]


# -----------------------------------
# PostgreSQL statistics
# -----------------------------------


def postgres_query(query):
    output = command(
        *COMPOSE,
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "myapp_user",
        "-d",
        "myapp_db",
        "-t",
        "-A",
        "-v",
        "ON_ERROR_STOP=1",
        input_text=query,
    )

    return json.loads(output)


def get_postgres_stats():
    query = """
        SELECT json_build_object(
            'connections', numbackends,
            'committed_transactions', xact_commit,
            'rolled_back_transactions', xact_rollback,
            'blocks_read', blks_read,
            'blocks_hit', blks_hit,
            'rows_inserted', tup_inserted,
            'rows_updated', tup_updated,
            'deadlocks', deadlocks,
            'temp_bytes', temp_bytes
        )
        FROM pg_stat_database
        WHERE datname = current_database();
    """

    return postgres_query(query)


def get_postgres_waits():
    query = """
        SELECT COALESCE(
            json_agg(row_to_json(w)),
            '[]'::json
        )
        FROM (
            SELECT
                state,
                wait_event_type,
                wait_event,
                COUNT(*) AS connections
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND pid <> pg_backend_pid()
            GROUP BY
                state,
                wait_event_type,
                wait_event
            ORDER BY COUNT(*) DESC
        ) w;
    """

    return postgres_query(query)


# -----------------------------------
# Redis statistics
# -----------------------------------


def redis_command(*args):
    return command(
        *COMPOSE,
        "exec",
        "-T",
        "redis",
        "redis-cli",
        "--raw",
        *args,
    )


def parse_redis_info(output):
    result = {}

    for line in output.splitlines():
        if not line or line.startswith("#"):
            continue

        if ":" not in line:
            continue

        key, value = line.split(":", 1)

        try:
            value = int(value)
        except ValueError:
            try:
                value = float(value)
            except ValueError:
                pass

        result[key] = value

    return result


def get_redis_stats():
    info = parse_redis_info(redis_command("INFO"))

    fields = [
        "connected_clients",
        "used_memory",
        "used_memory_peak",
        "instantaneous_ops_per_sec",
        "total_commands_processed",
        "total_error_replies",
        "used_cpu_sys",
        "used_cpu_user",
        "aof_delayed_fsync",
        "aof_pending_bio_fsync",
        "blocked_clients",
    ]

    stats = {key: info.get(key) for key in fields}

    stats["stream_length"] = int(
        redis_command(
            "XLEN",
            "herald:notifications",
        )
    )

    stats["delayed_retries"] = int(
        redis_command(
            "ZCARD",
            "herald:delayed",
        )
    )

    groups = command(
        *COMPOSE,
        "exec",
        "-T",
        "redis",
        "redis-cli",
        "--json",
        "XINFO",
        "GROUPS",
        "herald:notifications",
    )

    parsed_groups = json.loads(groups)

    # Redis CLI may return alternating key/value arrays.
    normalized_groups = []

    for group in parsed_groups:
        if isinstance(group, list):
            group = dict(zip(group[::2], group[1::2]))

        normalized_groups.append(group)

    stats["consumer_groups"] = normalized_groups

    return stats


# -----------------------------------
# Host machine statistics (Linux)
# -----------------------------------


def read_cpu():
    with open("/proc/stat") as file:
        values = file.readline().split()[1:9]

    values = [int(value) for value in values]

    idle = values[3] + values[4]

    return {
        "total": sum(values),
        "idle": idle,
        "iowait": values[4],
    }


def get_host_stats(previous_cpu):
    current_cpu = read_cpu()

    total_delta = current_cpu["total"] - previous_cpu["total"]

    idle_delta = current_cpu["idle"] - previous_cpu["idle"]

    iowait_delta = current_cpu["iowait"] - previous_cpu["iowait"]

    cpu_percent = 100 * (total_delta - idle_delta) / total_delta if total_delta > 0 else None

    iowait_percent = 100 * iowait_delta / total_delta if total_delta > 0 else None

    memory = {}

    with open("/proc/meminfo") as file:
        for line in file:
            key, value = line.split(":", 1)

            memory[key] = int(value.strip().split()[0])

    stats = {
        "cpu_percent": cpu_percent,
        "iowait_percent": iowait_percent,
        "total_memory_mb": (memory["MemTotal"] / 1024),
        "available_memory_mb": (memory["MemAvailable"] / 1024),
        "swap_used_mb": (memory["SwapTotal"] - memory["SwapFree"]) / 1024,
    }

    return stats, current_cpu


# -----------------------------------
# Monitoring loop
# -----------------------------------


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--label",
        required=True,
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=5,
    )

    args = parser.parse_args()

    if args.interval <= 0:
        parser.error("Interval must be positive")

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = RESULTS_DIR / f"{args.label}-resources.jsonl"

    previous_cpu = read_cpu()

    print(f"Monitoring project: {PROJECT}")
    print(f"Saving measurements to: {path}")
    print("Press Ctrl+C to stop.\n")

    try:
        with path.open("a") as file:
            while True:
                started = time.monotonic()

                sample = {
                    "timestamp": (datetime.now(UTC).isoformat()),
                    "epoch_seconds": time.time(),
                }

                collectors = {
                    "docker": get_docker_stats,
                    "postgres": get_postgres_stats,
                    "postgres_waits": get_postgres_waits,
                    "redis": get_redis_stats,
                }

                for name, collector in collectors.items():
                    try:
                        sample[name] = collector()
                    except Exception as error:
                        sample[name] = {"error": str(error)}

                host, previous_cpu = get_host_stats(previous_cpu)

                sample["host"] = host

                sample["collection_seconds"] = time.monotonic() - started

                file.write(json.dumps(sample) + "\n")

                file.flush()

                cpu = host["cpu_percent"]

                print(
                    f"CPU: {cpu:.1f}% | Available RAM: {host['available_memory_mb']:.0f} MB | Sample: {sample['collection_seconds']:.2f}s",
                    flush=True,
                )

                time.sleep(
                    max(
                        0,
                        args.interval - (time.monotonic() - started),
                    )
                )

    except KeyboardInterrupt:
        print("\nMonitoring stopped.")

    print(f"Evidence saved to: {path}")


if __name__ == "__main__":
    main()
