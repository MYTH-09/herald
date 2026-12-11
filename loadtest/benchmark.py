import argparse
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

PROJECT_NAME = "herald-loadtest"

COMPOSE = [
    "docker",
    "compose",
    "-p",
    PROJECT_NAME,
]

DATABASE_URL = "postgresql+asyncpg://myapp_user:myapp_password@localhost:5432/myapp_db"

REDIS_URL = "redis://localhost:6379/0"


def run_command(command, env=None):
    print(
        "\n$ " + " ".join(command),
        flush=True,
    )

    subprocess.run(
        command,
        cwd=ROOT,
        env=env,
        check=True,
    )


def compose(*args):
    run_command([*COMPOSE, *args])


def wait_for_api(timeout=60):
    import httpx

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        try:
            response = httpx.get(
                "http://localhost:8000/healthz",
                timeout=2,
            )

            if response.status_code == 200:
                print("API is ready.")
                return

        except httpx.RequestError:
            pass

        time.sleep(1)

    raise RuntimeError("API failed to become ready")


def stop_other_environments():
    # Preserve existing database volumes.
    run_command(
        [
            "docker",
            "compose",
            "down",
        ]
    )

    run_command(
        [
            "docker",
            "compose",
            "-p",
            "herald-chaos",
            "down",
        ]
    )


def reset_environment(workers):
    print("\n" + "=" * 60)
    print(f"Preparing benchmark with {workers} worker(s)")
    print("=" * 60)

    # Delete only the disposable load-test environment.
    compose(
        "down",
        "-v",
        "--remove-orphans",
    )

    compose(
        "up",
        "-d",
        "--wait",
        "postgres",
        "redis",
    )

    env = os.environ.copy()
    env["DATABASE_URL"] = DATABASE_URL
    env["REDIS_URL"] = REDIS_URL

    run_command(
        [
            sys.executable,
            "-m",
            "alembic",
            "upgrade",
            "head",
        ],
        env=env,
    )

    compose(
        "up",
        "-d",
        "--build",
        "--scale",
        f"worker={workers}",
        "api",
        "worker",
        "relay",
        "scheduler",
    )

    wait_for_api()

    compose("ps")

    # Allow services to settle before generating traffic.
    time.sleep(5)


def run_benchmark(workers, profile):
    reset_environment(workers)

    existing_reports = set(RESULTS_DIR.glob("loadtest-*-report.json"))

    env = os.environ.copy()

    env["LOADTEST_COMPOSE_PROJECT"] = PROJECT_NAME
    env["DATABASE_URL"] = DATABASE_URL
    env["REDIS_URL"] = REDIS_URL

    result = subprocess.run(
        [
            sys.executable,
            "loadtest/run.py",
            "--profile",
            profile,
        ],
        cwd=ROOT,
        env=env,
    )

    new_reports = set(RESULTS_DIR.glob("loadtest-*-report.json")) - existing_reports

    if len(new_reports) != 1:
        raise RuntimeError("Expected exactly one new benchmark report")

    report_path = new_reports.pop()

    report = json.loads(report_path.read_text())

    report["workers"] = workers
    report["compose_project"] = PROJECT_NAME
    report["benchmark_exit_code"] = result.returncode

    report_path.write_text(json.dumps(report, indent=2))

    print(f"\nSaved benchmark: {report_path}")

    return {
        "workers": workers,
        "report": report_path.name,
        "exit_code": result.returncode,
        "drained": report.get("drained"),
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--workers",
        nargs="+",
        type=int,
        default=[1, 2, 4],
    )

    parser.add_argument(
        "--profile",
        choices=["smoke", "full"],
        default="smoke",
    )

    args = parser.parse_args()

    if any(worker < 1 for worker in args.workers):
        parser.error("Worker counts must be positive")

    if len(set(args.workers)) != len(args.workers):
        parser.error("Worker counts must be unique")

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    suite_id = f"suite-{uuid.uuid4()}"

    suite_path = RESULTS_DIR / f"{suite_id}.json"

    suite = {
        "suite_id": suite_id,
        "profile": args.profile,
        "created_at": datetime.now(UTC).isoformat(),
        "runs": [],
    }

    stop_other_environments()

    for workers in args.workers:
        result = run_benchmark(
            workers,
            args.profile,
        )

        suite["runs"].append(result)

        suite_path.write_text(json.dumps(suite, indent=2))

        # Stop on incomplete drainage so that the
        # database and Redis evidence are preserved.
        if not result["drained"]:
            print("\nDrainage failed. Stopping benchmark suite.")
            break

        # Give the laptop a short cooldown period.
        time.sleep(10)

    print("\nBenchmark Suite")
    print(json.dumps(suite, indent=2))

    print(f"\nSuite saved to: {suite_path}")

    if len(suite["runs"]) != len(args.workers) or any(run["exit_code"] != 0 for run in suite["runs"]):
        raise SystemExit("Suite completed with failed or overloaded experiments. Inspect reports.")

    print("\nBENCHMARK SUITE COMPLETED")


if __name__ == "__main__":
    main()
