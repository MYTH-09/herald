import asyncio
import os
import subprocess
import time
import uuid
from pathlib import Path

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import DATABASE_URL

PROJECT_ROOT = Path(__file__).resolve().parent.parent

BASE_URL = os.getenv(
    "TEST_BASE_URL",
    "http://localhost:8000",
)

DELIVERY_TIMEOUT = 30


@pytest.fixture
def client():
    with httpx.Client(
        base_url=BASE_URL,
        timeout=5.0,
    ) as http_client:
        yield http_client


def create_headers():
    return {
        "Idempotency-Key": str(uuid.uuid4()),
        "X-Client-Id": "reliability_test",
    }


def create_payload():
    return {
        "user_id": "test_user",
        "channel": "email",
        "priority": "normal",
        "payload": {
            "to": "test@example.com",
            "subject": "Reliability Test",
            "body": "Testing Herald reliability.",
        },
    }


def create_notification(client):
    response = client.post(
        "/v1/notifications",
        headers=create_headers(),
        json=create_payload(),
    )

    assert response.status_code == 202, response.text

    return response.json()["id"]


def compose(*args):
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert result.returncode == 0, (
        f"Docker Compose command failed: {args}\n"
        f"STDOUT: {result.stdout}\n"
        f"STDERR: {result.stderr}"
    )

    return result.stdout


@pytest.fixture
def client():
    with httpx.Client(
        base_url=BASE_URL,
        timeout=5.0,
    ) as http_client:
        yield http_client


def create_headers():
    return {
        "Idempotency-Key": str(uuid.uuid4()),
        "X-Client-Id": "reliability_test",
    }


def create_payload():
    return {
        "user_id": "test_user",
        "channel": "email",
        "priority": "normal",
        "payload": {
            "to": "test@example.com",
            "subject": "Reliability Test",
            "body": "Testing Herald reliability.",
        },
    }


def create_notification(client):
    response = client.post(
        "/v1/notifications",
        headers=create_headers(),
        json=create_payload(),
    )

    assert response.status_code == 202, response.text

    return response.json()["id"]


async def _query_database(query, params):
    engine = create_async_engine(DATABASE_URL)

    try:
        async with engine.connect() as connection:
            result = await connection.execute(
                text(query),
                params,
            )

            return [dict(row) for row in result.mappings().all()]

    finally:
        await engine.dispose()


def query_database(query, **params):
    return asyncio.run(_query_database(query, params))


def wait_for_delivery(
    client,
    notification_id,
    timeout=DELIVERY_TIMEOUT,
):
    deadline = time.monotonic() + timeout
    last_status = None

    while time.monotonic() < deadline:
        response = client.get(f"/v1/notifications/{notification_id}")

        assert response.status_code == 200, response.text

        data = response.json()
        last_status = data["status"]

        if last_status == "delivered":
            return data

        if last_status == "dead":
            pytest.fail(f"Notification {notification_id} is dead")

        time.sleep(0.2)

    pytest.fail(
        f"Notification {notification_id} was not delivered "
        f"within {timeout} seconds. "
        f"Last status: {last_status}"
    )


def wait_for_api(client, timeout=30):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        try:
            response = client.get("/healthz")

            if response.status_code == 200:
                return

        except httpx.RequestError:
            pass

        time.sleep(0.5)

    pytest.fail("API did not become available")


def wait_for_database_delivery(
    notification_id,
    timeout=DELIVERY_TIMEOUT,
):
    deadline = time.monotonic() + timeout
    last_status = None

    while time.monotonic() < deadline:
        rows = query_database(
            """
            SELECT status, attempts, delivered_at
            FROM notifications
            WHERE id = CAST(:notification_id AS UUID)
            """,
            notification_id=notification_id,
        )

        if rows:
            last_status = rows[0]["status"]

            if last_status == "delivered":
                return rows[0]

            if last_status == "dead":
                pytest.fail(f"Notification {notification_id} is dead")

        time.sleep(0.2)

    pytest.fail(
        f"Notification {notification_id} was not delivered. Last status: {last_status}"
    )


@pytest.mark.integration
def test_duplicate_request_creates_one_outbox_row(client):
    headers = create_headers()
    payload = create_payload()

    # First request
    first = client.post(
        "/v1/notifications",
        headers=headers,
        json=payload,
    )

    assert first.status_code == 202, first.text

    notification_id = first.json()["id"]

    # Identical duplicate request
    second = client.post(
        "/v1/notifications",
        headers=headers,
        json=payload,
    )

    assert second.status_code == 200, second.text
    assert second.json()["id"] == notification_id

    # Same key with a different payload
    payload["payload"]["body"] = "Different message"

    third = client.post(
        "/v1/notifications",
        headers=headers,
        json=payload,
    )

    assert third.status_code == 409, third.text

    # Verify notification count
    notifications = query_database(
        """
        SELECT id
        FROM notifications
        WHERE client_id = :client_id
        AND idempotency_key = :idempotency_key
        """,
        client_id=headers["X-Client-Id"],
        idempotency_key=headers["Idempotency-Key"],
    )

    assert len(notifications) == 1
    assert str(notifications[0]["id"]) == notification_id

    # Verify outbox count
    outbox = query_database(
        """
        SELECT id, notification_id
        FROM outbox
        WHERE notification_id = CAST(:notification_id AS UUID)
        """,
        notification_id=notification_id,
    )

    assert len(outbox) == 1


@pytest.mark.integration
@pytest.mark.chaos
def test_notification_survives_api_crash(client):
    try:
        # Prevent publication to Redis
        compose("stop", "relay")

        # Accept and persist a notification
        notification_id = create_notification(client)

        # Verify notification is accepted
        response = client.get(f"/v1/notifications/{notification_id}")

        assert response.status_code == 200

        data = response.json()

        assert data["status"] == "accepted"
        assert data["attempts"] == 0

        # Verify the outbox record is unpublished
        rows = query_database(
            """
            SELECT published_at
            FROM outbox
            WHERE notification_id = CAST(:notification_id AS UUID)
            """,
            notification_id=notification_id,
        )

        assert len(rows) == 1
        assert rows[0]["published_at"] is None

        # Abruptly terminate the API process
        compose("kill", "-s", "SIGKILL", "api")

        # Resume publication
        compose("start", "relay")

        # Verify delivery directly through PostgreSQL
        data = wait_for_database_delivery(notification_id)

        assert data["status"] == "delivered"
        assert data["attempts"] == 1
        assert data["delivered_at"] is not None

        # Verify successful outbox publication
        rows = query_database(
            """
            SELECT published_at
            FROM outbox
            WHERE notification_id = CAST(:notification_id AS UUID)
            """,
            notification_id=notification_id,
        )

        assert len(rows) == 1
        assert rows[0]["published_at"] is not None

    finally:
        # Restore services even if an assertion fails
        compose("up", "-d", "api", "relay")
        wait_for_api(client)


@pytest.mark.integration
@pytest.mark.chaos
def test_redis_outage_and_recovery(client):
    notification_ids = []
    number_of_notifications = 10

    try:
        # Simulate Redis outage
        compose("stop", "redis")

        # API must continue accepting notifications
        for _ in range(number_of_notifications):
            notification_id = create_notification(client)

            notification_ids.append(notification_id)

        assert len(set(notification_ids)) == (number_of_notifications)

        # Verify all notifications are safely persisted
        for notification_id in notification_ids:
            response = client.get(f"/v1/notifications/{notification_id}")

            assert response.status_code == 200

            data = response.json()

            assert data["status"] == "accepted"
            assert data["attempts"] == 0

            rows = query_database(
                """
                SELECT published_at
                FROM outbox
                WHERE notification_id = CAST(:notification_id AS UUID)
                """,
                notification_id=notification_id,
            )

            assert len(rows) == 1
            assert rows[0]["published_at"] is None

        # Restore Redis
        compose("start", "redis")

        # Ensure worker is available
        compose("up", "-d", "worker")

        # Relay must recover without being restarted
        for notification_id in notification_ids:
            data = wait_for_delivery(
                client,
                notification_id,
            )

            assert data["status"] == "delivered"
            assert data["attempts"] == 1
            assert len(data["delivery_attempts"]) == 1

            rows = query_database(
                """
                SELECT published_at
                FROM outbox
                WHERE notification_id = CAST(:notification_id AS UUID)
                """,
                notification_id=notification_id,
            )

            assert len(rows) == 1
            assert rows[0]["published_at"] is not None

    finally:
        # Restore infrastructure even if the test fails
        compose("up", "-d", "redis", "worker", "relay")
