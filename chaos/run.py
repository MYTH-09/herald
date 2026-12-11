import argparse
import asyncio
import json
import os
import random
import subprocess
import sys
import time
import uuid
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import httpx
from redis.asyncio import Redis
from redis.exceptions import RedisError

ROOT = Path(__file__).resolve().parents[1]

PROJECT_NAME = "herald-chaos"

API_URL = "http://localhost:8000"

DATABASE_URL = "postgresql+asyncpg://myapp_user:myapp_password@localhost:5432/myapp_db"

REDIS_URL = "redis://localhost:6379/0"

DEFAULT_WORKERS = 4

DEFAULT_REQUESTS = 10_000
DEFAULT_CONCURRENCY = 50
DEFAULT_DUPLICATE_RATE = 0.05

CLIENT_ID = "herald-chaos"
PROVIDER_LATENCY_MS = 150

PROVIDER_OUTAGE_SECONDS = 60

WORKER_DOWNTIME_SECONDS = 5
RELAY_DOWNTIME_SECONDS = 8

PRIMARY_PROVIDER = "email_primary"
SECONDARY_PROVIDER = "email_secondary"

STREAM_NAME = "herald:notifications"
CONSUMER_GROUP = "herald:workers"
SUBMISSION_RATE = 100

DRAIN_TIMEOUT_SECONDS = 900
DRAIN_POLL_INTERVAL = 2
DRAIN_STABLE_CHECKS = 3
DELAYED_KEY = "herald:delayed"


@dataclass(frozen=True)
class NotificationRequest:
    idempotency_key: str
    payload: dict


@dataclass(frozen=True)
class RequestResult:
    idempotency_key: str
    notification_id: str | None
    status_code: int | None
    error: str | None = None


class ChaosLogger:
    def __init__(self):
        self.started_at = time.monotonic()
        self.events = []

        self.run_id = str(uuid.uuid4())

        results_dir = ROOT / "chaos" / "results"
        results_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.log_file = results_dir / f"{self.run_id}-events.jsonl"

    def log(self, event, **details):
        entry = {
            "timestamp": datetime.now(UTC).isoformat(),
            "elapsed_seconds": round(
                time.monotonic() - self.started_at,
                3,
            ),
            "event": event,
            **details,
        }

        self.events.append(entry)

        with self.log_file.open("a") as file:
            file.write(json.dumps(entry) + "\n")

        print(
            f"[CHAOS +{entry['elapsed_seconds']:.2f}s] {event} | {details}",
            flush=True,
        )

    def failure_count(self):
        return sum(entry["event"] == "fault_injected" for entry in self.events)


def compose(*args):
    command = [
        "docker",
        "compose",
        "-p",
        PROJECT_NAME,
        *args,
    ]
    subprocess.run(command, cwd=ROOT, check=True)


async def get_backlog():
    output = await async_compose(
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
        "-c",
        """
        SELECT COUNT(*)
        FROM notifications
        WHERE status NOT IN ('delivered', 'dead');
        """,
    )

    return int(output.strip())


async def get_unpublished_outbox_count():
    output = await async_compose(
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
        "-c",
        """
        SELECT COUNT(*)
        FROM outbox
        WHERE published_at IS NULL;
        """,
    )

    return int(output.strip())


async def get_pending_count(redis_connection):
    try:
        result = await redis_connection.xpending(
            STREAM_NAME,
            CONSUMER_GROUP,
        )

        return result["pending"]

    except RedisError:
        return None


async def capture_system_state(redis_connection):
    backlog, unpublished, pending = await asyncio.gather(
        get_backlog(),
        get_unpublished_outbox_count(),
        get_pending_count(redis_connection),
    )
    return {
        "backlog": backlog,
        "unpublished_outbox": unpublished,
        "pending_messages": pending,
    }


async def should_inject(logger, redis_connection, fault):
    state = await capture_system_state(redis_connection)
    if state["backlog"] == 0:
        logger.log("fault_skipped", fault=fault, reason="No unfinished notifications", **state)
        return None
    return state


async def restart_redis(logger, redis_connection):
    fault = "redis_restart"
    state = await should_inject(logger, redis_connection, fault)
    if state is None:
        return
    logger.log("fault_started", fault=fault, **state)
    await async_compose("restart", "redis")
    logger.log("fault_injected", fault=fault, **state)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            if await redis_connection.ping():
                rate = await redis_connection.hget(f"herald:provider:{PRIMARY_PROVIDER}:config", "failure_rate")
                logger.log("fault_recovered", fault=fault, primary_failure_rate=rate)
                return
        except RedisError:
            pass
        await asyncio.sleep(1)
    raise RuntimeError("Redis did not recover within 30 seconds")


async def get_running_workers():
    output = await async_compose(
        "ps",
        "--status",
        "running",
        "-q",
        "worker",
    )

    return [container_id for container_id in output.splitlines() if container_id]


async def crash_random_worker(
    logger,
    redis_connection,
    downtime=WORKER_DOWNTIME_SECONDS,
):
    fault = "worker_crash"

    state = await should_inject(
        logger,
        redis_connection,
        fault,
    )

    if state is None:
        return

    workers = await get_running_workers()

    if not workers:
        logger.log(
            "fault_skipped",
            fault=fault,
            reason="No running workers",
        )
        return

    worker_id = random.choice(workers)

    logger.log(
        "fault_started",
        fault=fault,
        worker_id=worker_id,
        **state,
    )

    await run_command(
        "docker",
        "kill",
        "--signal",
        "SIGKILL",
        worker_id,
    )

    try:
        logger.log(
            "fault_injected",
            fault=fault,
            worker_id=worker_id,
            **state,
        )

        await asyncio.sleep(downtime)

    finally:
        await run_command(
            "docker",
            "start",
            worker_id,
        )

        logger.log(
            "fault_recovered",
            fault=fault,
            worker_id=worker_id,
        )


async def configure_chaos_providers(
    redis_connection,
):
    for provider in (
        PRIMARY_PROVIDER,
        SECONDARY_PROVIDER,
    ):
        await redis_connection.hset(
            f"herald:provider:{provider}:config",
            mapping={
                "failure_rate": 0,
                "permanent_rate": 0,
                "outage": 0,
                "latency_ms": PROVIDER_LATENCY_MS,
            },
        )


async def primary_provider_outage(
    logger,
    redis_connection,
    duration=PROVIDER_OUTAGE_SECONDS,
):
    fault = "primary_provider_outage"

    state = await should_inject(
        logger,
        redis_connection,
        fault,
    )

    if state is None:
        return

    config_key = f"herald:provider:{PRIMARY_PROVIDER}:config"

    previous_rate = await redis_connection.hget(
        config_key,
        "failure_rate",
    )

    logger.log(
        "fault_started",
        fault=fault,
        duration_seconds=duration,
        **state,
    )

    await redis_connection.hset(config_key, "failure_rate", 1.0)

    try:
        logger.log(
            "fault_injected",
            fault=fault,
            failure_rate=1.0,
            **state,
        )

        await asyncio.sleep(duration)

    finally:
        await redis_connection.hset(
            config_key,
            "failure_rate",
            previous_rate or "0",
        )

        logger.log(
            "fault_recovered",
            fault=fault,
            failure_rate=previous_rate or "0",
        )


async def crash_relay(
    logger,
    redis_connection,
    downtime=RELAY_DOWNTIME_SECONDS,
):
    fault = "relay_crash"

    state = await should_inject(
        logger,
        redis_connection,
        fault,
    )

    if state is None:
        return

    logger.log(
        "fault_started",
        fault=fault,
        **state,
    )

    await async_compose(
        "kill",
        "-s",
        "SIGKILL",
        "relay",
    )

    try:
        logger.log(
            "fault_injected",
            fault=fault,
            **state,
        )

        await asyncio.sleep(downtime)

        unpublished = await get_unpublished_outbox_count()

        logger.log(
            "relay_down_observation",
            unpublished_outbox=unpublished,
        )

    finally:
        await async_compose(
            "start",
            "relay",
        )

        logger.log(
            "fault_recovered",
            fault=fault,
        )


async def run_command(*args):
    process = await asyncio.create_subprocess_exec(
        *args,
        cwd=ROOT,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    try:
        stdout, stderr = await process.communicate()
    except asyncio.CancelledError:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
        await process.communicate()
        raise

    if process.returncode != 0:
        raise RuntimeError(f"Command failed: {' '.join(args)}\n{stderr.decode()}")

    return stdout.decode().strip()


async def async_compose(*args):
    return await run_command(
        "docker",
        "compose",
        "-p",
        PROJECT_NAME,
        *args,
    )


def reset_environment(workers):
    print("\nResetting chaos environment...")

    config = json.loads(
        subprocess.check_output(
            ["docker", "compose", "-p", PROJECT_NAME, "config", "--format", "json"],
            cwd=ROOT,
            text=True,
        )
    )
    for volume in config.get("volumes", {}).values():
        if volume.get("external") or not volume.get("name", "").startswith(PROJECT_NAME + "_"):
            raise RuntimeError("Refusing to reset a non-isolated volume")

    # Stop development containers without
    # deleting their persistent volumes.
    subprocess.run(
        ["docker", "compose", "down"],
        cwd=ROOT,
        check=True,
    )

    # Remove only the chaos project's data.
    compose(
        "down",
        "-v",
        "--remove-orphans",
    )

    print("\nStarting PostgreSQL and Redis...")

    compose(
        "up",
        "-d",
        "--wait",
        "postgres",
        "redis",
    )

    print("\nApplying database migrations...")

    env = os.environ.copy()
    env["DATABASE_URL"] = DATABASE_URL

    subprocess.run(
        [
            sys.executable,
            "-m",
            "alembic",
            "upgrade",
            "head",
        ],
        cwd=ROOT,
        env=env,
        check=True,
    )

    print(f"\nStarting Herald with {workers} workers...")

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


async def wait_for_api(timeout=60):
    deadline = time.monotonic() + timeout

    async with httpx.AsyncClient(
        timeout=2,
    ) as client:
        while time.monotonic() < deadline:
            try:
                response = await client.get(f"{API_URL}/healthz")

                if response.status_code == 200:
                    print("\nAPI is ready.")
                    return

            except httpx.RequestError:
                pass

            await asyncio.sleep(1)

    raise RuntimeError("API failed to become ready")


def generate_requests(count):
    return [
        NotificationRequest(
            idempotency_key=str(uuid.uuid4()),
            payload={
                "user_id": f"chaos_user_{i}",
                "channel": "email",
                "priority": "normal",
                "payload": {
                    "to": f"user{i}@example.com",
                    "subject": "Herald Chaos Test",
                    "body": f"Notification {i}",
                },
            },
        )
        for i in range(count)
    ]


async def send_notification(
    client,
    semaphore,
    request,
):
    async with semaphore:
        try:
            response = await client.post(
                "/v1/notifications",
                headers={
                    "X-Client-Id": CLIENT_ID,
                    "Idempotency-Key": (request.idempotency_key),
                },
                json=request.payload,
            )

            if response.status_code not in {200, 202}:
                return RequestResult(
                    idempotency_key=(request.idempotency_key),
                    notification_id=None,
                    status_code=response.status_code,
                    error=response.text,
                )

            try:
                notification_id = str(uuid.UUID(response.json()["id"]))
            except (ValueError, KeyError, TypeError, AttributeError):
                return RequestResult(
                    idempotency_key=(request.idempotency_key),
                    notification_id=None,
                    status_code=response.status_code,
                    error="Invalid notification ID",
                )

            return RequestResult(
                idempotency_key=(request.idempotency_key),
                notification_id=notification_id,
                status_code=response.status_code,
            )

        except httpx.RequestError as exc:
            return RequestResult(
                idempotency_key=(request.idempotency_key),
                notification_id=None,
                status_code=None,
                error=str(exc),
            )


async def submit_requests(
    client,
    requests,
    concurrency,
    label,
    rate=None,
):
    semaphore = asyncio.Semaphore(concurrency)

    async def paced_send(request, index):
        if rate is not None:
            target = started_at + index / rate

            await asyncio.sleep(max(0, target - time.monotonic()))

        return await send_notification(
            client,
            semaphore,
            request,
        )

    started_at = time.monotonic()

    tasks = [asyncio.create_task(paced_send(request, index)) for index, request in enumerate(requests)]

    results = []

    for task in asyncio.as_completed(tasks):
        result = await task
        results.append(result)

        completed = len(results)

        if completed % 500 == 0 or completed == len(tasks):
            print(f"{label}: {completed}/{len(tasks)} completed")

    elapsed = time.monotonic() - started_at

    print(f"{label} finished in {elapsed:.2f} seconds")

    return results


async def run_workload(
    request_count,
    concurrency,
    duplicate_rate,
):
    requests = generate_requests(request_count)

    duplicate_count = int(request_count * duplicate_rate)

    # Reproducible selection of duplicate requests.
    rng = random.Random(42)

    duplicate_requests = rng.sample(
        requests,
        duplicate_count,
    )

    limits = httpx.Limits(
        max_connections=concurrency,
        max_keepalive_connections=concurrency,
    )

    async with httpx.AsyncClient(
        base_url=API_URL,
        timeout=30,
        limits=limits,
    ) as client:
        print("\nSubmitting original requests...")

        original_results = await submit_requests(
            client,
            requests,
            concurrency,
            label="Original requests",
            rate=SUBMISSION_RATE,
        )

        print("\nSubmitting duplicate requests...")

        duplicate_results = await submit_requests(
            client,
            duplicate_requests,
            concurrency,
            label="Duplicate requests",
        )

    return (
        requests,
        original_results,
        duplicate_results,
    )


def analyse_requests(
    requests,
    original_results,
    duplicate_results,
):
    original_ids = {result.idempotency_key: result.notification_id for result in original_results if result.notification_id is not None}

    requested_ids = {result.notification_id for result in original_results + duplicate_results if result.notification_id is not None}

    duplicates_matched = 0
    duplicate_mismatches = []
    duplicate_unverified = []

    for result in duplicate_results:
        original_id = original_ids.get(result.idempotency_key)

        if original_id is None or result.notification_id is None:
            duplicate_unverified.append(asdict(result))

        elif original_id == result.notification_id and result.status_code == 200:
            duplicates_matched += 1

        else:
            duplicate_mismatches.append(
                {
                    "idempotency_key": (result.idempotency_key),
                    "original_id": original_id,
                    "duplicate_id": (result.notification_id),
                    "status_code": result.status_code,
                }
            )

    original_failures = [asdict(result) for result in original_results if result.notification_id is None]

    summary = {
        "logical_requests": len(requests),
        "original_http_requests": len(original_results),
        "duplicate_http_requests": len(duplicate_results),
        "total_http_requests": (len(original_results) + len(duplicate_results)),
        "original_requests_with_id": len(original_ids),
        "original_request_failures": len(original_failures),
        "unique_returned_notification_ids": len(requested_ids),
        "duplicates_correctly_deduplicated": (duplicates_matched),
        "duplicate_mismatches": len(duplicate_mismatches),
        "duplicate_unverified": len(duplicate_unverified),
        "http_status_counts": dict(Counter(str(result.status_code) for result in (original_results + duplicate_results))),
    }

    return {
        "summary": summary,
        "requested_ids": sorted(requested_ids),
        "original_failures": original_failures,
        "duplicate_mismatches": duplicate_mismatches,
        "duplicate_unverified": duplicate_unverified,
    }


def save_results(
    requests,
    original_results,
    duplicate_results,
    analysis,
    run_id,
):
    results_dir = ROOT / "chaos" / "results"

    results_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_file = results_dir / f"{run_id}.json"

    report = {
        "run_id": run_id,
        "requests": [asdict(request) for request in requests],
        "original_results": [asdict(result) for result in original_results],
        "duplicate_results": [asdict(result) for result in duplicate_results],
        **analysis,
    }

    with output_file.open("w") as file:
        json.dump(
            report,
            file,
            indent=2,
        )

    print(f"\nResults saved to: {output_file}")

    return output_file


@dataclass(frozen=True)
class DrainState:
    unfinished_notifications: int
    unpublished_outbox: int
    delayed_retries: int
    pending_messages: int

    @property
    def is_drained(self) -> bool:
        return all(value == 0 for value in asdict(self).values())


async def get_delayed_count(redis_connection):
    return await redis_connection.zcard(DELAYED_KEY)


async def get_drain_state(redis_connection):
    unfinished, unpublished, delayed, pending = await asyncio.gather(
        get_backlog(),
        get_unpublished_outbox_count(),
        get_delayed_count(redis_connection),
        get_pending_count(redis_connection),
    )
    if pending is None:
        raise RuntimeError("Unable to inspect Redis pending entries")
    return DrainState(unfinished, unpublished, delayed, pending)


async def diagnostic_sql(query):
    return await async_compose(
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
        "-c",
        query,
    )


async def print_drain_diagnostics(redis_connection):
    operations = [
        (
            "Notification status distribution",
            lambda: diagnostic_sql("SELECT status, COUNT(*) FROM notifications GROUP BY status ORDER BY status;"),
        ),
        (
            "Stuck notifications",
            lambda: diagnostic_sql(
                "SELECT id, status, attempts, created_at FROM notifications WHERE status NOT IN ('delivered', 'dead') ORDER BY created_at LIMIT 20;"
            ),
        ),
        (
            "Unpublished outbox entries",
            lambda: diagnostic_sql("SELECT id, notification_id FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 20;"),
        ),
        (
            "Redis pending entries",
            lambda: redis_connection.xpending_range(
                STREAM_NAME,
                CONSUMER_GROUP,
                min="-",
                max="+",
                count=20,
            ),
        ),
        (
            "Delayed retries",
            lambda: redis_connection.zrange(
                DELAYED_KEY,
                0,
                19,
                withscores=True,
            ),
        ),
        ("Redis consumer groups", lambda: redis_connection.xinfo_groups(STREAM_NAME)),
        ("Docker container status", lambda: async_compose("ps", "-a")),
    ]
    diagnostics = {}
    print("\n========== DRAIN DIAGNOSTICS ==========")
    for label, operation in operations:
        try:
            result = await asyncio.wait_for(operation(), timeout=5)
        except Exception as exc:
            result = {"inspection_error": repr(exc)}
        diagnostics[label] = result
        print(f"\n--- {label} ---\n{result}")
    return diagnostics


async def wait_for_drain(logger, redis_connection, timeout=DRAIN_TIMEOUT_SECONDS):
    started_at = time.monotonic()
    deadline = started_at + timeout
    stable_checks = 0
    last_state = None
    last_error = None
    logger.log("drain_started", timeout_seconds=timeout)

    while (remaining := deadline - time.monotonic()) > 0:
        try:
            state = await asyncio.wait_for(
                get_drain_state(redis_connection),
                timeout=min(10, remaining),
            )
            last_state = state
            last_error = None
            stable_checks = stable_checks + 1 if state.is_drained else 0
            logger.log("drain_progress", **asdict(state), stable_checks=stable_checks)
            if stable_checks >= DRAIN_STABLE_CHECKS and time.monotonic() <= deadline:
                elapsed = round(time.monotonic() - started_at, 3)
                logger.log("drain_completed", duration_seconds=elapsed, **asdict(state))
                return {"drained": True, "duration_seconds": elapsed, "final_state": asdict(state)}
        except Exception as exc:
            stable_checks = 0
            last_error = repr(exc)
            logger.log("drain_inspection_error", error=last_error)
        remaining = deadline - time.monotonic()
        if remaining > 0:
            await asyncio.sleep(min(DRAIN_POLL_INTERVAL, remaining))

    elapsed = round(time.monotonic() - started_at, 3)
    final_state = asdict(last_state) if last_state is not None else None
    logger.log("drain_timeout", duration_seconds=elapsed, last_state=final_state, last_error=last_error)
    diagnostics = await print_drain_diagnostics(redis_connection)
    return {
        "drained": False,
        "duration_seconds": elapsed,
        "final_state": final_state,
        "last_error": last_error,
        "diagnostics": diagnostics,
    }


async def get_database_notifications():
    output = await async_compose(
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
        "-c",
        "SELECT COALESCE(json_object_agg(id::text, status), '{}'::json) FROM notifications;",
    )
    return json.loads(output)


async def get_provider_receipts(redis_connection):
    provider_receipts = {}
    async for key in redis_connection.scan_iter(match="herald:provider:*:received_keys"):
        provider = key.split(":")[2]
        receipts = await redis_connection.hgetall(key)
        provider_receipts[provider] = {notification_id: int(count) for notification_id, count in receipts.items()}
    return provider_receipts


def aggregate_provider_receipts(provider_receipts):
    delivery_counts = Counter()
    receiving_providers = {}
    for provider, receipts in provider_receipts.items():
        for notification_id, count in receipts.items():
            if count < 1:
                raise ValueError(f"Invalid receipt count for {notification_id}")
            delivery_counts[notification_id] += count
            receiving_providers.setdefault(notification_id, []).append(provider)
    return delivery_counts, receiving_providers


def reconcile_notifications(requested_ids, database_notifications, provider_receipts):
    requested = set(requested_ids)
    delivery_counts, receiving_providers = aggregate_provider_receipts(provider_receipts)
    received = set(delivery_counts)
    database_ids = set(database_notifications)
    delivered = {n for n, status in database_notifications.items() if status == "delivered"}
    lost_ids = requested - received
    duplicate_ids = {n: count for n, count in delivery_counts.items() if count > 1}
    cross_provider_duplicates = {n: sorted(providers) for n, providers in receiving_providers.items() if len(providers) > 1}
    unexpected_dead_ids = {n for n, status in database_notifications.items() if status == "dead"}
    delivered_without_receipt = delivered - received
    received_without_delivered = received - delivered
    status_mismatch_ids = delivered_without_receipt | received_without_delivered
    missing_database_ids = requested - database_ids
    unexpected_database_ids = database_ids - requested
    unexpected_provider_ids = received - requested
    unfinished_ids = {n for n, status in database_notifications.items() if status not in {"delivered", "dead"}}
    summary = {
        "requested_notifications": len(requested),
        "database_notifications": len(database_ids),
        "database_delivered": len(delivered),
        "unique_provider_receipts": len(received),
        "total_delivery_effects": sum(delivery_counts.values()),
        "lost": len(lost_ids),
        "duplicates": len(duplicate_ids),
        "excess_deliveries": sum(count - 1 for count in duplicate_ids.values()),
        "cross_provider_duplicates": len(cross_provider_duplicates),
        "unexpected_dead": len(unexpected_dead_ids),
        "status_mismatches": len(status_mismatch_ids),
        "missing_database_notifications": len(missing_database_ids),
        "unexpected_database_notifications": len(unexpected_database_ids),
        "unexpected_provider_receipts": len(unexpected_provider_ids),
        "unfinished_notifications": len(unfinished_ids),
        "provider_delivery_counts": {p: sum(r.values()) for p, r in provider_receipts.items()},
    }
    passed = bool(requested) and not any(
        (
            lost_ids,
            duplicate_ids,
            unexpected_dead_ids,
            status_mismatch_ids,
            missing_database_ids,
            unexpected_database_ids,
            unexpected_provider_ids,
            unfinished_ids,
        )
    )
    return {
        "passed": passed,
        "summary": summary,
        "details": {
            "lost_ids": sorted(lost_ids),
            "duplicate_ids": duplicate_ids,
            "cross_provider_duplicates": cross_provider_duplicates,
            "unexpected_dead_ids": sorted(unexpected_dead_ids),
            "status_mismatch_ids": sorted(status_mismatch_ids),
            "delivered_without_receipt": sorted(delivered_without_receipt),
            "received_without_delivered": sorted(received_without_delivered),
            "missing_database_ids": sorted(missing_database_ids),
            "unexpected_database_ids": sorted(unexpected_database_ids),
            "unexpected_provider_ids": sorted(unexpected_provider_ids),
            "unfinished_ids": sorted(unfinished_ids),
        },
        "evidence": {
            "database_notifications": database_notifications,
            "provider_receipts": provider_receipts,
        },
    }


async def run_reconciliation(logger, redis_connection, requested_ids):
    logger.log("reconciliation_started", requested_notifications=len(requested_ids))
    database_notifications, provider_receipts = await asyncio.wait_for(
        asyncio.gather(get_database_notifications(), get_provider_receipts(redis_connection)),
        timeout=30,
    )
    result = reconcile_notifications(requested_ids, database_notifications, provider_receipts)
    logger.log("reconciliation_completed", passed=result["passed"], **result["summary"])
    return result


async def ci_provider_outage(logger, redis_connection):
    await primary_provider_outage(logger, redis_connection, duration=15)


def fault_schedule(profile):
    if profile == "ci":
        return [(2, crash_random_worker), (4, ci_provider_outage), (7, crash_relay)]
    return [
        (5, crash_random_worker),
        (12, primary_provider_outage),
        (22, crash_random_worker),
        (32, crash_relay),
        (45, restart_redis),
        (55, crash_random_worker),
    ]


def build_final_report(analysis, profile, elapsed):
    workload = analysis["summary"]
    chaos = analysis["chaos"]
    drain = analysis["drain"]
    reconciliation = analysis["reconciliation"]
    metrics = reconciliation.get("summary", {})
    failures = []
    if not drain["drained"]:
        failures.append("System did not drain")
    if not reconciliation["passed"]:
        failures.append("Reconciliation failed or unavailable")
    if (
        workload["original_request_failures"]
        or workload["duplicate_mismatches"]
        or workload["duplicate_unverified"]
        or workload["original_requests_with_id"] != workload["logical_requests"]
        or workload["unique_returned_notification_ids"] != workload["logical_requests"]
        or workload["duplicates_correctly_deduplicated"] != workload["duplicate_http_requests"]
    ):
        failures.append("Workload verification failed")
    if (
        chaos["injected_failures"] != chaos["planned_failures"]
        or chaos["recovered_failures"] != chaos["planned_failures"]
        or chaos["fault_errors"]
        or chaos["skipped_failures"]
    ):
        failures.append("Fault verification failed")
    return {
        "run_id": chaos["run_id"],
        "profile": profile,
        "result": "FAIL" if failures else "PASS",
        "total_requested": workload["logical_requests"],
        "duplicate_requests_sent": workload["duplicate_http_requests"],
        "events_planned": chaos["planned_failures"],
        "events_injected": chaos["injected_failures"],
        "events_recovered": chaos["recovered_failures"],
        "drain_phase_seconds": drain["duration_seconds"],
        "elapsed_seconds": round(elapsed, 3),
        **{
            key: metrics.get(key)
            for key in (
                "lost",
                "duplicates",
                "unexpected_dead",
                "status_mismatches",
                "database_delivered",
            )
        },
        "failure_reasons": failures,
    }


def save_final_report(report):
    lines = [
        "# Herald chaos experiment",
        "",
        f"**Result: {report['result']}**",
        "",
        "| Metric | Value |",
        "| --- | --- |",
    ]
    for key, value in report.items():
        if key != "failure_reasons":
            lines.append(f"| {key.replace('_', ' ').capitalize()} | {value if value is not None else 'Not verified'} |")
    lines += [
        "",
        "Failure reasons: " + ("; ".join(report["failure_reasons"]) or "None"),
        "",
        "Provider receipts are simulated delivery evidence, not an exactly-once guarantee.",
    ]
    path = ROOT / "chaos" / "results" / f"{report['run_id']}-report.md"
    path.write_text("\n".join(lines) + "\n")
    print("\n" + "\n".join(lines))
    print(f"\nReport saved to: {path}")


async def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
    )

    parser.add_argument(
        "--requests",
        type=int,
        default=DEFAULT_REQUESTS,
    )

    parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
    )

    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=DEFAULT_DUPLICATE_RATE,
    )

    parser.add_argument(
        "--drain-timeout",
        type=int,
        default=DRAIN_TIMEOUT_SECONDS,
        help="Maximum seconds to wait for queue drainage",
    )
    parser.add_argument("--profile", choices=["full", "ci"], default="full")
    args = parser.parse_args()
    if args.drain_timeout < 1:
        parser.error("--drain-timeout must be positive")

    if (
        min(
            args.workers,
            args.requests,
            args.concurrency,
        )
        < 1
    ):
        parser.error("Workers, requests and concurrency must be positive")

    if not 0 <= args.duplicate_rate <= 1:
        parser.error("Duplicate rate must be between 0 and 1")

    reset_environment(args.workers)

    await wait_for_api()

    compose("ps")

    redis_connection = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=2,
    )
    try:
        await configure_chaos_providers(redis_connection)
        logger = ChaosLogger()
        logger.log(
            "run_started",
            workers=args.workers,
            requests=args.requests,
            concurrency=args.concurrency,
            duplicate_rate=args.duplicate_rate,
            submission_rate=SUBMISSION_RATE,
            provider_latency_ms=PROVIDER_LATENCY_MS,
        )
        chaos_task = asyncio.create_task(run_chaos_timeline(logger, redis_connection, args.profile))
        try:
            requests, original_results, duplicate_results = await run_workload(
                request_count=args.requests,
                concurrency=args.concurrency,
                duplicate_rate=args.duplicate_rate,
            )
        finally:
            await chaos_task

        drain_result = await wait_for_drain(logger, redis_connection, args.drain_timeout)
        analysis = analyse_requests(requests, original_results, duplicate_results)
        analysis["drain"] = drain_result
        if drain_result["drained"]:
            try:
                reconciliation_result = await run_reconciliation(logger, redis_connection, analysis["requested_ids"])
            except Exception as exc:
                logger.log("reconciliation_error", error=repr(exc))
                reconciliation_result = {"passed": False, "error": repr(exc)}
        else:
            reconciliation_result = {
                "passed": False,
                "skipped": True,
                "reason": "System did not drain",
            }
        analysis["reconciliation"] = reconciliation_result
        analysis["chaos"] = {
            "run_id": logger.run_id,
            "planned_failures": len(fault_schedule(args.profile)),
            "injected_failures": logger.failure_count(),
            "recovered_failures": sum(e["event"] == "fault_recovered" for e in logger.events),
            "skipped_failures": sum(e["event"] == "fault_skipped" for e in logger.events),
            "fault_errors": sum(e["event"] == "fault_error" for e in logger.events),
            "events": logger.events,
        }
        report = build_final_report(analysis, args.profile, time.monotonic() - logger.started_at)
        analysis["final_report"] = report
        save_results(requests, original_results, duplicate_results, analysis, logger.run_id)
        save_final_report(report)
        print("\nWorkload Summary")
        print(json.dumps(analysis["summary"], indent=2))
        print("\nChaos Summary")
        print(json.dumps({k: v for k, v in analysis["chaos"].items() if k != "events"}, indent=2))
        print(f"Event log: {logger.log_file}")
        print("\nDrain Summary")
        print(json.dumps(drain_result, indent=2))
        print("\nReconciliation Summary")
        print(json.dumps(reconciliation_result.get("summary", reconciliation_result), indent=2))
        if report["result"] != "PASS":
            raise SystemExit("Chaos test failed: " + "; ".join(report["failure_reasons"]))
        print("\nCHAOS TEST PASSED")
    finally:
        await redis_connection.aclose()


async def run_scheduled_fault(
    delay,
    fault_function,
    logger,
    redis_connection,
):
    await asyncio.sleep(delay)

    try:
        await fault_function(
            logger,
            redis_connection,
        )

    except Exception as exc:
        logger.log(
            "fault_error",
            fault=fault_function.__name__,
            error=str(exc),
        )


async def run_chaos_timeline(
    logger,
    redis_connection,
    profile="full",
):
    schedule = fault_schedule(profile)

    logger.log(
        "timeline_started",
        planned_failures=len(schedule),
    )

    await asyncio.gather(
        *[
            run_scheduled_fault(
                delay,
                fault_function,
                logger,
                redis_connection,
            )
            for delay, fault_function in schedule
        ]
    )

    logger.log(
        "timeline_completed",
        injected_failures=logger.failure_count(),
    )


if __name__ == "__main__":
    asyncio.run(main())
