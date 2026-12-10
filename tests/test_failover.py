import time
import uuid

import httpx
import pytest
from redis import Redis

from app.core.config import REDIS_URL

pytestmark = pytest.mark.integration

API_URL = "http://localhost:8000"

PROVIDERS = (
    "email_primary",
    "email_secondary",
)


@pytest.fixture
def redis_connection():
    connection = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
    )

    keys = []

    for name in PROVIDERS:
        prefix = f"herald:provider:{name}"

        keys.extend(
            [
                f"{prefix}:config",
                f"{prefix}:breaker",
                f"{prefix}:breaker:failures",
            ]
        )

    # Run against an idle development/test deployment.
    connection.delete(*keys)

    try:
        yield connection
    finally:
        connection.delete(*keys)
        connection.close()


@pytest.fixture
def client():
    with httpx.Client(
        base_url=API_URL,
        timeout=5,
    ) as connection:
        yield connection


def configure_provider(
    redis_connection,
    provider_name,
    **settings,
):
    redis_connection.hset(
        f"herald:provider:{provider_name}:config",
        mapping=settings,
    )


def create_notification(client):
    response = client.post(
        "/v1/notifications",
        headers={
            "Idempotency-Key": str(uuid.uuid4()),
            "X-Client-Id": "failover_test",
        },
        json={
            "user_id": "test_user",
            "channel": "email",
            "priority": "normal",
            "payload": {
                "to": "test@example.com",
                "subject": "Failover Test",
                "body": "Testing automatic failover",
            },
        },
    )

    assert response.status_code == 202

    return response.json()["id"]


def wait_for_terminal_status(
    client,
    notification_id,
    timeout=60,
):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        response = client.get(f"/v1/notifications/{notification_id}")

        assert response.status_code == 200

        notification = response.json()

        if notification["status"] in {
            "delivered",
            "dead",
        }:
            return notification

        time.sleep(0.1)

    pytest.fail(f"Notification {notification_id} did not reach a terminal status")


def test_primary_failure_secondary_success(
    client,
    redis_connection,
):
    configure_provider(
        redis_connection,
        "email_primary",
        outage=1,
    )

    notification_id = create_notification(client)

    result = wait_for_terminal_status(
        client,
        notification_id,
    )

    assert result["status"] == "delivered"
    assert result["attempts"] == 1

    attempts = result["delivery_attempts"]

    assert len(attempts) == 2

    assert attempts[0]["provider"] == "email_primary"
    assert attempts[0]["outcome"] == "retryable_error"
    assert attempts[0]["attempt_no"] == 1

    assert attempts[1]["provider"] == "email_secondary"
    assert attempts[1]["outcome"] == "success"
    assert attempts[1]["attempt_no"] == 1

    assert (
        redis_connection.hget(
            "herald:provider:email_secondary:received_keys",
            notification_id,
        )
        == "1"
    )

    assert (
        redis_connection.hget(
            "herald:provider:successful_sends",
            notification_id,
        )
        == "1"
    )


def test_open_primary_circuit_is_skipped(
    client,
    redis_connection,
):
    # Use Redis server time, just like the breaker.
    seconds, microseconds = redis_connection.time()

    now = seconds * 1000 + microseconds // 1000

    redis_connection.hset(
        "herald:provider:email_primary:breaker",
        mapping={
            "state": "open",
            "opened_at": now,
            "generation": 1,
            "probe_token": "",
            "probe_deadline": 0,
        },
    )

    notification_id = create_notification(client)

    result = wait_for_terminal_status(
        client,
        notification_id,
    )

    assert result["status"] == "delivered"
    assert result["attempts"] == 1

    attempts = result["delivery_attempts"]

    assert len(attempts) == 2

    assert attempts[0]["provider"] == "email_primary"
    assert attempts[0]["outcome"] == "circuit_open"
    assert attempts[0]["latency_ms"] == 0

    assert attempts[1]["provider"] == "email_secondary"
    assert attempts[1]["outcome"] == "success"

    assert (
        redis_connection.hget(
            "herald:provider:email_primary:received_keys",
            notification_id,
        )
        is None
    )


def test_permanent_error_stops_failover(
    client,
    redis_connection,
):
    configure_provider(
        redis_connection,
        "email_primary",
        permanent_rate=1,
    )

    notification_id = create_notification(client)

    result = wait_for_terminal_status(
        client,
        notification_id,
    )

    assert result["status"] == "dead"
    assert result["attempts"] == 1

    attempts = result["delivery_attempts"]

    assert len(attempts) == 1

    assert attempts[0]["provider"] == "email_primary"
    assert attempts[0]["outcome"] == "permanent_error"


def test_all_providers_fail(
    client,
    redis_connection,
):
    for name in PROVIDERS:
        configure_provider(
            redis_connection,
            name,
            outage=1,
        )

    notification_id = create_notification(client)

    result = wait_for_terminal_status(
        client,
        notification_id,
    )

    assert result["status"] == "dead"
    assert result["attempts"] == 5

    attempts = result["delivery_attempts"]

    assert len(attempts) == 10

    for attempt_no in range(1, 6):
        claim_attempts = [
            attempt for attempt in attempts if attempt["attempt_no"] == attempt_no
        ]

        assert [attempt["provider"] for attempt in claim_attempts] == list(PROVIDERS)

        assert all(
            attempt["outcome"]
            in {
                "retryable_error",
                "circuit_open",
            }
            for attempt in claim_attempts
        )

    assert (
        redis_connection.hget(
            "herald:provider:successful_sends",
            notification_id,
        )
        is None
    )
