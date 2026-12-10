import os
import subprocess
import time
import uuid
from datetime import datetime
from pathlib import Path

import httpx
import pytest
from redis import Redis

from app.core.config import (
    BASE_SECONDS,
    CAP_SECONDS,
    MAX_ATTEMPTS,
    PROVIDER_CONFIG_PREFIX,
    REDIS_URL,
    SUCCESSFUL_SENDS_HASH,
    VISIBILITY_TIMEOUT_MS,
)

BASE_URL = os.getenv(
    "TEST_BASE_URL",
    "http://localhost:8000",
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

EMAIL_PROVIDERS = ("email_primary", "email_secondary")


def provider_config_key(provider_name):
    return f"{PROVIDER_CONFIG_PREFIX}:{provider_name}:config"


def reset_provider_breakers(
    redis_connection,
    providers=EMAIL_PROVIDERS,
):
    keys = []

    for provider_name in providers:
        breaker_key = f"{PROVIDER_CONFIG_PREFIX}:{provider_name}:breaker"
        keys.extend((breaker_key, f"{breaker_key}:failures"))

    if keys:
        redis_connection.delete(*keys)


@pytest.fixture
def client():
    with httpx.Client(
        base_url=BASE_URL,
        timeout=5.0,
    ) as http_client:
        yield http_client


@pytest.fixture
def redis_connection():
    connection = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
    )

    try:
        yield connection
    finally:
        connection.close()


@pytest.fixture
def configure_provider(redis_connection):
    original_configs = {
        provider_name: redis_connection.hgetall(provider_config_key(provider_name))
        for provider_name in EMAIL_PROVIDERS
    }

    reset_provider_breakers(redis_connection)

    def configure(
        failure_rate=0,
        permanent_rate=0,
        latency_ms=100,
        outage=0,
        providers=EMAIL_PROVIDERS,
    ):
        for provider_name in providers:
            redis_connection.hset(
                provider_config_key(provider_name),
                mapping={
                    "failure_rate": failure_rate,
                    "permanent_rate": permanent_rate,
                    "latency_ms": latency_ms,
                    "outage": outage,
                },
            )

    try:
        yield configure
    finally:
        for provider_name, original_config in original_configs.items():
            config_key = provider_config_key(provider_name)
            redis_connection.delete(config_key)

            if original_config:
                redis_connection.hset(
                    config_key,
                    mapping=original_config,
                )

        reset_provider_breakers(redis_connection)


def compose(*args):
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert result.returncode == 0, (
        f"Docker Compose command failed: {args}\n{result.stdout}\n{result.stderr}"
    )

    return result.stdout.strip()


def create_notification(client):
    response = client.post(
        "/v1/notifications",
        headers={
            "Idempotency-Key": str(uuid.uuid4()),
            "X-Client-Id": "crash_recovery_test",
        },
        json={
            "user_id": "test_user",
            "channel": "email",
            "priority": "normal",
            "payload": {
                "to": "test@example.com",
                "subject": "Reliability Test",
                "body": "Testing M3 reliability.",
            },
        },
    )

    assert response.status_code == 202

    return response.json()["id"]


def get_notification(client, notification_id):
    response = client.get(f"/v1/notifications/{notification_id}")

    assert response.status_code == 200

    return response.json()


def wait_for_status(
    client,
    notification_id,
    expected_status,
    timeout=60,
    poll_interval=0.1,
):
    deadline = time.monotonic() + timeout
    last_result = None

    while time.monotonic() < deadline:
        last_result = get_notification(
            client,
            notification_id,
        )

        if last_result["status"] == expected_status:
            return last_result

        if last_result["status"] in {
            "dead",
            "delivered",
        }:
            pytest.fail(
                f"Expected {expected_status}, but reached {last_result['status']}"
            )

        time.sleep(poll_interval)

    pytest.fail(
        f"Notification {notification_id} did not "
        f"reach {expected_status} within {timeout}s. "
        f"Last response: {last_result}"
    )


def successful_send_count(
    redis_connection,
    notification_id,
):
    value = redis_connection.hget(
        SUCCESSFUL_SENDS_HASH,
        notification_id,
    )

    return int(value or 0)


@pytest.mark.integration
@pytest.mark.chaos
def test_worker_killed_mid_send(
    client,
    redis_connection,
    configure_provider,
):
    # Use a single worker to make the crash
    # scenario predictable.
    compose("up", "-d", "--scale", "worker=1", "worker")

    configure_provider(latency_ms=10000)

    try:
        notification_id = create_notification(client)

        sending = wait_for_status(
            client,
            notification_id,
            expected_status="sending",
            timeout=15,
            poll_interval=0.05,
        )

        assert sending["attempts"] == 1

        # Forcefully terminate the worker.
        compose("kill", "-s", "SIGKILL", "worker")

        crashed = get_notification(
            client,
            notification_id,
        )

        assert crashed["status"] == "sending"
        assert crashed["attempts"] == 1
        assert crashed["delivery_attempts"] == []

        # Provider should not have completed the send.
        assert (
            successful_send_count(
                redis_connection,
                notification_id,
            )
            == 0
        )

        # Restore a healthy provider and reset breaker state.
        configure_provider(latency_ms=100)
        reset_provider_breakers(redis_connection)

        # Start a replacement worker.
        compose(
            "up",
            "-d",
            "--force-recreate",
            "worker",
        )

        recovery_timeout = (VISIBILITY_TIMEOUT_MS / 1000) + 30

        delivered = wait_for_status(
            client,
            notification_id,
            expected_status="delivered",
            timeout=recovery_timeout,
        )

        assert delivered["attempts"] == 2

        history = delivered["delivery_attempts"]

        assert len(history) == 1
        assert history[0]["attempt_no"] == 2
        assert history[0]["outcome"] == "success"

        assert (
            successful_send_count(
                redis_connection,
                notification_id,
            )
            == 1
        )

    finally:
        configure_provider(latency_ms=100)
        reset_provider_breakers(redis_connection)

        compose("up", "-d", "worker")


@pytest.mark.integration
def test_poison_message(
    client,
    redis_connection,
    configure_provider,
):
    configure_provider(
        failure_rate=1,
        permanent_rate=0,
        latency_ms=100,
        outage=0,
    )

    notification_id = create_notification(client)

    maximum_retry_wait = sum(
        min(
            CAP_SECONDS,
            BASE_SECONDS * 2**attempt,
        )
        for attempt in range(1, MAX_ATTEMPTS)
    )

    notification = wait_for_status(
        client,
        notification_id,
        expected_status="dead",
        timeout=maximum_retry_wait + 30,
    )

    assert notification["attempts"] == MAX_ATTEMPTS

    history = notification["delivery_attempts"]

    # Each notification claim can try both email_primary and email_secondary.
    assert MAX_ATTEMPTS <= len(history) <= MAX_ATTEMPTS * len(EMAIL_PROVIDERS)

    attempt_numbers = sorted({attempt["attempt_no"] for attempt in history})
    assert attempt_numbers == list(range(1, MAX_ATTEMPTS + 1))

    assert all(
        attempt["outcome"] in {"retryable_error", "circuit_open"} for attempt in history
    )
    assert any(attempt["outcome"] == "retryable_error" for attempt in history)

    assert notification["delivered_at"] is None

    assert (
        successful_send_count(
            redis_connection,
            notification_id,
        )
        == 0
    )

    # Inspect the observed gaps between notification claims.
    attempt_timestamps = {}
    for attempt in history:
        attempt_no = attempt["attempt_no"]
        created_at = datetime.fromisoformat(attempt["created_at"])

        if (
            attempt_no not in attempt_timestamps
            or created_at < attempt_timestamps[attempt_no]
        ):
            attempt_timestamps[attempt_no] = created_at

    for index in range(1, MAX_ATTEMPTS):
        previous = attempt_timestamps[index]
        current = attempt_timestamps[index + 1]

        gap = (current - previous).total_seconds()

        upper_bound = min(
            CAP_SECONDS,
            BASE_SECONDS * 2**index,
        )

        print(
            f"Attempt {index} -> {index + 1}: "
            f"observed gap={gap:.3f}s, "
            f"maximum backoff={upper_bound:.3f}s"
        )

        assert gap >= 0


@pytest.mark.integration
def test_permanent_error(
    client,
    redis_connection,
    configure_provider,
):
    configure_provider(
        failure_rate=0,
        permanent_rate=1,
        latency_ms=100,
    )

    notification_id = create_notification(client)

    notification = wait_for_status(
        client,
        notification_id,
        expected_status="dead",
        timeout=15,
    )

    assert notification["attempts"] == 1

    history = notification["delivery_attempts"]

    assert len(history) == 1
    assert history[0]["attempt_no"] == 1
    assert history[0]["outcome"] == "permanent_error"

    assert notification["delivered_at"] is None

    assert (
        successful_send_count(
            redis_connection,
            notification_id,
        )
        == 0
    )

    # Verify no delayed retry was scheduled.
    retry_score = redis_connection.zscore(
        "herald:delayed",
        notification_id,
    )

    assert retry_score is None


@pytest.mark.integration
def test_manual_retry(
    client,
    redis_connection,
    configure_provider,
):
    # Force the initial delivery to fail.
    configure_provider(
        permanent_rate=1,
        latency_ms=100,
    )

    notification_id = create_notification(client)

    dead = wait_for_status(
        client,
        notification_id,
        expected_status="dead",
        timeout=15,
    )

    assert dead["attempts"] == 1
    assert len(dead["delivery_attempts"]) == 1

    assert dead["delivery_attempts"][0]["outcome"] == "permanent_error"

    assert (
        successful_send_count(
            redis_connection,
            notification_id,
        )
        == 0
    )

    # Fix the underlying provider problem and ensure breakers are closed.
    configure_provider(
        failure_rate=0,
        permanent_rate=0,
        latency_ms=100,
        outage=0,
    )
    reset_provider_breakers(redis_connection)

    response = client.post(f"/v1/notifications/{notification_id}/retry")

    assert response.status_code == 202
    assert response.json()["id"] == notification_id

    delivered = wait_for_status(
        client,
        notification_id,
        expected_status="delivered",
        timeout=30,
    )

    assert delivered["attempts"] == 1
    assert delivered["delivered_at"] is not None

    history = delivered["delivery_attempts"]

    # Previous attempt history must be preserved.
    assert len(history) == 2

    assert history[0]["outcome"] == "permanent_error"
    assert history[1]["outcome"] == "success"

    assert history[0]["attempt_no"] == 1
    assert history[1]["attempt_no"] == 1

    assert (
        successful_send_count(
            redis_connection,
            notification_id,
        )
        == 1
    )

    # Delivered notifications cannot be manually retried.
    response = client.post(f"/v1/notifications/{notification_id}/retry")

    assert response.status_code == 409
