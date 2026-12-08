import os
import time
import uuid

import httpx
import pytest

BASE_URL = os.getenv(
    "TEST_BASE_URL",
    "http://localhost:8000",
)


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
        "X-Client-Id": "integration_test",
    }


def create_payload():
    return {
        "user_id": "test_user",
        "channel": "email",
        "priority": "normal",
        "payload": {
            "to": "test@example.com",
            "subject": "Integration Test",
            "body": "Hello from Herald!",
        },
    }


@pytest.mark.integration
def test_notification_is_delivered(client):
    # Create a notification
    response = client.post(
        "/v1/notifications",
        json=create_payload(),
        headers=create_headers(),
    )

    assert response.status_code == 202, response.text

    notification_id = response.json()["id"]

    # Poll until the notification is delivered
    deadline = time.monotonic() + 10
    last_status = None

    while time.monotonic() < deadline:
        remaining = deadline - time.monotonic()

        response = client.get(
            f"/v1/notifications/{notification_id}",
            timeout=min(2.0, max(0.001, remaining)),
        )

        assert response.status_code == 200, response.text

        data = response.json()
        last_status = data["status"]

        if last_status == "delivered":
            assert data["attempts"] == 1
            assert data["delivered_at"] is not None

            attempts = data["delivery_attempts"]

            assert len(attempts) == 1
            assert attempts[0]["attempt_no"] == 1
            assert attempts[0]["outcome"] == "success"

            return

        time.sleep(0.2)

    pytest.fail(
        f"Notification {notification_id} was not delivered "
        f"within 10 seconds. Last status: {last_status}"
    )


@pytest.mark.integration
def test_duplicate_request_returns_same_id(client):
    headers = create_headers()
    payload = create_payload()

    # First request
    first = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert first.status_code == 202, first.text

    # Duplicate request with the same idempotency key
    second = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert second.status_code == 200, second.text

    # Both requests must return the same notification ID
    assert first.json()["id"] == second.json()["id"]
