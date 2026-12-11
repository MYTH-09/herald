import argparse
import csv
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "loadtest" / "results"

POLL_INTERVAL = 2
DRAIN_TIMEOUT = 900

COMPOSE_PROJECT = os.getenv("LOADTEST_COMPOSE_PROJECT")

COMPOSE = ["docker", "compose"]

if COMPOSE_PROJECT:
    COMPOSE.extend(["-p", COMPOSE_PROJECT])


def run_command(*args):
    result = subprocess.run(
        args,
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )

    return result.stdout.strip()


def postgres(query, run_id):
    return (
        run_command(
            *COMPOSE,
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "myapp_user",
            "-d",
            "myapp_db",
            "-v",
            "ON_ERROR_STOP=1",
            "-v",
            f"run_id={run_id}",
            "-t",
            "-A",
            "-f",
            "-",
        )
        if False
        else postgres_query(query, run_id)
    )


def postgres_query(query, run_id, csv_output=False):
    command = [
        *COMPOSE,
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "myapp_user",
        "-d",
        "myapp_db",
        "-v",
        "ON_ERROR_STOP=1",
        "-v",
        f"run_id={run_id}",
    ]

    if csv_output:
        command.append("--csv")
    else:
        command.extend(["-t", "-A"])

    result = subprocess.run(
        command,
        input=query,
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )

    return result.stdout.strip()


def redis_command(*args):
    return run_command(
        *COMPOSE,
        "exec",
        "-T",
        "redis",
        "redis-cli",
        "--raw",
        *args,
    )


def get_state(run_id):
    query = """
        SELECT json_build_object(
            'accepted_total', COUNT(*),
            'delivered', COUNT(*) FILTER (
                WHERE status = 'delivered'
            ),
            'dead', COUNT(*) FILTER (
                WHERE status = 'dead'
            ),
            'unfinished', COUNT(*) FILTER (
                WHERE status NOT IN (
                    'delivered', 'dead'
                )
            ),
            'last_delivery_epoch_ms',
                EXTRACT(
                    EPOCH FROM MAX(delivered_at)
                ) * 1000,
            'unpublished_outbox', (
                SELECT COUNT(*)
                FROM outbox
                WHERE published_at IS NULL
            )
        )
        FROM notifications
        WHERE client_id = :'run_id';
    """

    state = json.loads(postgres_query(query, run_id))

    state["delayed"] = int(
        redis_command(
            "ZCARD",
            "herald:delayed",
        )
    )

    pending = redis_command(
        "XPENDING",
        "herald:notifications",
        "herald:workers",
    )

    state["pending"] = int(pending.splitlines()[0])

    state["timestamp"] = datetime.now(UTC).isoformat()

    state["epoch_seconds"] = time.time()

    return state


def is_drained(state):
    return all(
        state[key] == 0
        for key in (
            "unfinished",
            "unpublished_outbox",
            "delayed",
            "pending",
        )
    )


def record_sample(run_id, samples):
    state = get_state(run_id)

    samples.append(state)

    print(
        f"Accepted: {state['accepted_total']} | "
        f"Delivered: {state['delivered']} | "
        f"Backlog: {state['unfinished']} | "
        f"Dead: {state['dead']} | "
        f"Outbox: {state['unpublished_outbox']} | "
        f"Pending: {state['pending']}",
        flush=True,
    )

    return state


def run_k6(run_id, profile, samples):
    command = [
        "k6",
        "run",
        "-e",
        f"PROFILE={profile}",
        "-e",
        f"RUN_ID={run_id}",
        "loadtest/notifications.js",
    ]

    log_path = RESULTS_DIR / f"{run_id}-k6.log"

    with log_path.open("w") as log:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        try:
            while process.poll() is None:
                record_sample(run_id, samples)
                time.sleep(POLL_INTERVAL)

            return process.wait()

        finally:
            if process.poll() is None:
                process.terminate()

                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def wait_for_drain(run_id, samples):
    deadline = time.monotonic() + DRAIN_TIMEOUT
    stable_checks = 0
    state = None

    while time.monotonic() < deadline:
        state = record_sample(run_id, samples)

        if is_drained(state):
            stable_checks += 1
        else:
            stable_checks = 0

        if stable_checks >= 3:
            return True, state

        time.sleep(POLL_INTERVAL)

    return False, state


def execute_sql(filename, run_id):
    path = ROOT / "loadtest" / "sql" / filename

    output = postgres_query(
        path.read_text(),
        run_id,
        csv_output=True,
    )

    return list(csv.DictReader(output.splitlines()))


def metric_values(summary, name):
    return summary.get("metrics", {}).get(name, {}).get("values", {})


def analyse_k6(summary, profile):
    duration = metric_values(summary, "http_req_duration")

    errors = metric_values(summary, "notification_errors")

    requests = metric_values(summary, "http_reqs")

    dropped = metric_values(summary, "dropped_iterations")

    accepted = metric_values(summary, "notifications_accepted")

    completed = metric_values(summary, "request_completed_epoch_ms")

    stages = {}

    if profile == "full":
        for rate in (100, 500, 1000):
            latency = metric_values(
                summary,
                f"api_latency_{rate}",
            )

            attempted_count = metric_values(
                summary,
                f"attempted_{rate}",
            ).get("count", 0)

            accepted_count = metric_values(
                summary,
                f"accepted_{rate}",
            ).get("count", 0)

            stages[str(rate)] = {
                "target_rps": rate,
                "duration_seconds": 60,
                "attempted": attempted_count,
                "accepted": accepted_count,
                "actual_rps": (attempted_count / 60),
                "accepted_rps": (accepted_count / 60),
                "error_rate_percent": (100 * (attempted_count - accepted_count) / attempted_count if attempted_count else None),
                "p50_ms": latency.get("med"),
                "p95_ms": latency.get("p(95)"),
                "p99_ms": latency.get("p(99)"),
            }

    return {
        "total_requests": requests.get("count"),
        "actual_request_rate": requests.get("rate"),
        "accepted": accepted.get("count"),
        "error_rate_percent": (errors["rate"] * 100 if "rate" in errors else None),
        "dropped_iterations": dropped.get("count", 0),
        "api_p50_ms": duration.get("med"),
        "api_p95_ms": duration.get("p(95)"),
        "api_p99_ms": duration.get("p(99)"),
        "last_request_completed_epoch_ms": (completed.get("max")),
        "stages": stages,
    }


def save_samples(run_id, samples):
    path = RESULTS_DIR / f"{run_id}-samples.csv"

    if not samples:
        return

    with path.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(samples[0]),
        )

        writer.writeheader()
        writer.writerows(samples)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        choices=["smoke", "full"],
        default="smoke",
    )

    args = parser.parse_args()

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    run_id = f"loadtest-{uuid.uuid4()}"

    samples = []

    print(f"Run ID: {run_id}")

    initial_state = get_state(run_id)

    if not is_drained(initial_state):
        raise SystemExit("Existing workload has not drained")

    subprocess.run(
        [
            sys.executable,
            "loadtest/configure_providers.py",
        ],
        cwd=ROOT,
        check=True,
    )

    started_at = time.monotonic()

    k6_exit_code = run_k6(
        run_id,
        args.profile,
        samples,
    )

    drained, final_state = wait_for_drain(
        run_id,
        samples,
    )

    summary_path = RESULTS_DIR / f"{run_id}-summary.json"

    summary = json.loads(summary_path.read_text()) if summary_path.exists() else {}

    api_metrics = analyse_k6(
        summary,
        args.profile,
    )

    latency_rows = execute_sql(
        "latency.sql",
        run_id,
    )

    throughput_rows = execute_sql(
        "throughput.sql",
        run_id,
    )

    drain_time = None

    last_request = api_metrics["last_request_completed_epoch_ms"]

    last_delivery = final_state.get("last_delivery_epoch_ms") if final_state else None

    if drained and final_state["dead"] == 0 and last_request is not None and last_delivery is not None:
        drain_time = max(
            0,
            (last_delivery - last_request) / 1000,
        )

    report = {
        "run_id": run_id,
        "profile": args.profile,
        "k6_exit_code": k6_exit_code,
        "api_metrics": api_metrics,
        "end_to_end_latency": (latency_rows[0] if latency_rows else {}),
        "drained": drained,
        "delivery_drain_seconds": drain_time,
        "final_state": final_state,
        "delivery_throughput": throughput_rows,
        "total_elapsed_seconds": round(
            time.monotonic() - started_at,
            3,
        ),
    }

    report_path = RESULTS_DIR / f"{run_id}-report.json"

    report_path.write_text(json.dumps(report, indent=2))

    save_samples(run_id, samples)

    print("\nBenchmark Summary")

    print(
        json.dumps(
            {key: value for key, value in report.items() if key != "delivery_throughput"},
            indent=2,
        )
    )

    print(f"\nReport saved to: {report_path}")

    if (
        k6_exit_code != 0
        or not summary
        or not drained
        or final_state["dead"] > 0
        or api_metrics["accepted"] is None
        or final_state["delivered"] != api_metrics["accepted"]
    ):
        raise SystemExit("Benchmark verification failed")

    print("\nBENCHMARK COMPLETED")


if __name__ == "__main__":
    main()
