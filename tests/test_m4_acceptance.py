import os
import time
import uuid

import httpx
import pytest
from redis import Redis

from app.core.config import (
    BREAKER_COOLDOWN_MS,
    BREAKER_FAILURE_THRESHOLD,
    DELAYED_KEY,
    MAX_ATTEMPTS,
    REDIS_URL,
    SUCCESSFUL_SENDS_HASH,
)

pytestmark = pytest.mark.integration

API_URL = os.getenv(
    "API_URL",
    "http://localhost:8000",
)

PRIMARY = "email_primary"
SECONDARY = "email_secondary"

PROVIDERS = (PRIMARY, SECONDARY)

MESSAGE_COUNT = 20


def provider_key(name, suffix):
    return f"herald:provider:{name}:{suffix}"


@pytest.fixture
def redis_connection():
    connection = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
    )

    keys = [
        provider_key(name, suffix)
        for name in PROVIDERS
        for suffix in (
            "config",
            "breaker",
            "breaker:failures",
            "calls",
        )
    ]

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
    connection,
    name,
    **overrides,
):
    settings = {
        "failure_rate": 0,
        "permanent_rate": 0,
        "outage": 0,
        "latency_ms": 20,
    }

    settings.update(overrides)

    connection.hset(
        provider_key(name, "config"),
        mapping=settings,
    )


def provider_calls(connection, name):
    value = connection.get(provider_key(name, "calls"))

    return int(value or 0)


def breaker_state(connection, name):
    return (
        connection.hget(
            provider_key(name, "breaker"),
            "state",
        )
        or "closed"
    )


def successful_sends(connection, notification_id):
    value = connection.hget(
        SUCCESSFUL_SENDS_HASH,
        notification_id,
    )

    return int(value or 0)


def create_notification(client):
    response = client.post(
        "/v1/notifications",
        headers={
            "X-Client-Id": "m4_acceptance",
            "Idempotency-Key": str(uuid.uuid4()),
        },
        json={
            "user_id": "test_user",
            "channel": "email",
            "priority": "normal",
            "payload": {
                "to": "test@example.com",
                "subject": "M4 Acceptance Test",
                "body": "Testing provider reliability",
            },
        },
    )

    assert response.status_code == 202

    return response.json()["id"]


def create_notifications(client, count):
    return [create_notification(client) for _ in range(count)]


def get_notification(client, notification_id):
    response = client.get(f"/v1/notifications/{notification_id}")

    assert response.status_code == 200

    return response.json()


def wait_for_notifications(
    client,
    notification_ids,
    timeout=90,
):
    deadline = time.monotonic() + timeout

    pending = set(notification_ids)
    completed = {}

    while pending and time.monotonic() < deadline:
        for notification_id in list(pending):
            result = get_notification(
                client,
                notification_id,
            )

            if result["status"] in {
                "delivered",
                "dead",
            }:
                completed[notification_id] = result
                pending.remove(notification_id)

        if pending:
            time.sleep(0.1)

    assert not pending, f"Notifications did not finish: {pending}"

    return [completed[notification_id] for notification_id in notification_ids]


def test_breaker_opens_and_skips_primary(
    client,
    redis_connection,
):
    configure_provider(
        redis_connection,
        PRIMARY,
        failure_rate=1,
    )

    configure_provider(
        redis_connection,
        SECONDARY,
    )

    # Generate exactly K provider failures.
    notification_ids = create_notifications(
        client,
        BREAKER_FAILURE_THRESHOLD,
    )

    results = wait_for_notifications(
        client,
        notification_ids,
    )

    assert all(result["status"] == "delivered" for result in results)

    assert (
        breaker_state(
            redis_connection,
            PRIMARY,
        )
        == "open"
    )

    calls_before = provider_calls(
        redis_connection,
        PRIMARY,
    )

    assert calls_before == BREAKER_FAILURE_THRESHOLD

    # Send more notifications while the circuit is open.
    additional_ids = create_notifications(
        client,
        5,
    )

    additional_results = wait_for_notifications(
        client,
        additional_ids,
    )

    for result in additional_results:
        assert result["status"] == "delivered"
        assert result["attempts"] == 1

        attempts = result["delivery_attempts"]

        assert len(attempts) == 2

        assert attempts[0]["provider"] == PRIMARY
        assert attempts[0]["outcome"] == "circuit_open"
        assert attempts[0]["latency_ms"] == 0

        assert attempts[1]["provider"] == SECONDARY
        assert attempts[1]["outcome"] == "success"

    calls_after = provider_calls(
        redis_connection,
        PRIMARY,
    )

    assert calls_after == calls_before


def test_breaker_closes_after_recovery(
    client,
    redis_connection,
):
    configure_provider(
        redis_connection,
        PRIMARY,
        failure_rate=1,
    )

    configure_provider(
        redis_connection,
        SECONDARY,
    )

    notification_ids = create_notifications(
        client,
        BREAKER_FAILURE_THRESHOLD,
    )

    results = wait_for_notifications(
        client,
        notification_ids,
    )

    assert all(result["status"] == "delivered" for result in results)

    assert (
        breaker_state(
            redis_connection,
            PRIMARY,
        )
        == "open"
    )

    primary_calls_before = provider_calls(
        redis_connection,
        PRIMARY,
    )

    secondary_calls_before = provider_calls(
        redis_connection,
        SECONDARY,
    )

    # Restore the primary provider.
    configure_provider(
        redis_connection,
        PRIMARY,
        failure_rate=0,
    )

    # Wait for the breaker cool-down.
    time.sleep(BREAKER_COOLDOWN_MS / 1000 + 0.2)

    # The circuit remains open until a request
    # acquires a recovery probe.
    assert (
        breaker_state(
            redis_connection,
            PRIMARY,
        )
        == "open"
    )

    notification_id = create_notification(client)

    result = wait_for_notifications(
        client,
        [notification_id],
    )[0]

    assert result["status"] == "delivered"
    assert result["attempts"] == 1

    attempts = result["delivery_attempts"]

    assert len(attempts) == 1

    assert attempts[0]["provider"] == PRIMARY
    assert attempts[0]["outcome"] == "success"

    assert (
        breaker_state(
            redis_connection,
            PRIMARY,
        )
        == "closed"
    )

    assert (
        provider_calls(
            redis_connection,
            PRIMARY,
        )
        == primary_calls_before + 1
    )

    assert (
        provider_calls(
            redis_connection,
            SECONDARY,
        )
        == secondary_calls_before
    )

    assert (
        successful_sends(
            redis_connection,
            notification_id,
        )
        == 1
    )


def test_both_providers_down(
    client,
    redis_connection,
):
    for name in PROVIDERS:
        configure_provider(
            redis_connection,
            name,
            failure_rate=1,
        )

    notification_ids = create_notifications(
        client,
        3,
    )

    results = wait_for_notifications(
        client,
        notification_ids,
        timeout=90,
    )

    for notification_id, result in zip(
        notification_ids,
        results,
        strict=True,
    ):
        assert result["status"] == "dead"

        assert result["attempts"] == MAX_ATTEMPTS

        attempts = result["delivery_attempts"]

        assert len(attempts) == MAX_ATTEMPTS * 2

        for attempt_no in range(
            1,
            MAX_ATTEMPTS + 1,
        ):
            claim_attempts = [
                attempt for attempt in attempts if attempt["attempt_no"] == attempt_no
            ]

            assert [attempt["provider"] for attempt in claim_attempts] == list(
                PROVIDERS
            )

            assert all(
                attempt["outcome"]
                in {
                    "retryable_error",
                    "circuit_open",
                }
                for attempt in claim_attempts
            )

        assert (
            successful_sends(
                redis_connection,
                notification_id,
            )
            == 0
        )

        # No delayed retry should remain scheduled.
        assert (
            redis_connection.zscore(
                DELAYED_KEY,
                notification_id,
            )
            is None
        )

    # Verify notifications appear in the logical DLQ.
    dead_letter_ids = set()
    offset = 0

    while True:
        response = client.get(
            "/v1/dead-letters",
            params={
                "limit": 100,
                "offset": offset,
            },
        )

        assert response.status_code == 200

        page = response.json()

        dead_letter_ids.update(item["id"] for item in page["items"])

        offset += len(page["items"])

        if not page["items"] or offset >= page["total"]:
            break

    assert set(notification_ids).issubset(dead_letter_ids)

    # Verify terminal notifications remain terminal.
    time.sleep(2)

    for notification_id in notification_ids:
        result = get_notification(
            client,
            notification_id,
        )

        assert result["status"] == "dead"
        assert result["attempts"] == MAX_ATTEMPTS

        assert len(result["delivery_attempts"]) == MAX_ATTEMPTS * 2


def test_permanent_errors_do_not_trip_breaker(
    client,
    redis_connection,
):
    configure_provider(
        redis_connection,
        PRIMARY,
        permanent_rate=1,
    )

    configure_provider(
        redis_connection,
        SECONDARY,
    )

    notification_ids = create_notifications(
        client,
        MESSAGE_COUNT,
    )

    results = wait_for_notifications(
        client,
        notification_ids,
    )

    for result in results:
        assert result["status"] == "dead"
        assert result["attempts"] == 1

        attempts = result["delivery_attempts"]

        assert len(attempts) == 1

        assert attempts[0]["provider"] == PRIMARY
        assert attempts[0]["outcome"] == "permanent_error"

    assert (
        breaker_state(
            redis_connection,
            PRIMARY,
        )
        == "closed"
    )

    assert (
        redis_connection.zcard(
            provider_key(
                PRIMARY,
                "breaker:failures",
            )
        )
        == 0
    )

    assert (
        provider_calls(
            redis_connection,
            PRIMARY,
        )
        == MESSAGE_COUNT
    )

    assert (
        provider_calls(
            redis_connection,
            SECONDARY,
        )
        == 0
    )

    # Verify a valid notification can still be delivered.
    configure_provider(
        redis_connection,
        PRIMARY,
        permanent_rate=0,
    )

    notification_id = create_notification(client)

    result = wait_for_notifications(
        client,
        [notification_id],
    )[0]

    assert result["status"] == "delivered"

    assert result["delivery_attempts"][0]["provider"] == PRIMARY
