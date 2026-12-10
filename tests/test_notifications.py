import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import httpx
import pytest
from redis import Redis

from app.core.config import PROVIDER_CONFIG_PREFIX, REDIS_URL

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


@pytest.fixture
def healthy_providers():
    keys = []
    for provider_name in ("email_primary", "email_secondary"):
        prefix = f"{PROVIDER_CONFIG_PREFIX}:{provider_name}"
        keys.extend(
            (
                f"{prefix}:config",
                f"{prefix}:breaker",
                f"{prefix}:breaker:failures",
            )
        )

    connection = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        connection.delete(*keys)
        yield
    finally:
        connection.delete(*keys)
        connection.close()


@pytest.mark.integration
def test_notification_is_delivered(client, healthy_providers):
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


@pytest.mark.integration
def test_same_key_different_payload_returns_conflict(client):
    headers = create_headers()
    payload = create_payload()

    first = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert first.status_code == 202, first.text

    # Change the request content but keep the same key
    payload["payload"]["body"] = "Different message"

    second = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert second.status_code == 409, second.text


@pytest.mark.integration
def test_same_key_different_clients(client):
    headers = create_headers()
    payload = create_payload()

    first = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert first.status_code == 202, first.text

    headers["X-Client-Id"] = "another_client"

    second = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert second.status_code == 202, second.text

    assert first.json()["id"] != second.json()["id"]


@pytest.mark.integration
def test_same_key_reordered_payload_returns_same_id(client):
    headers = create_headers()
    payload = create_payload()

    first = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert first.status_code == 202, first.text

    payload["payload"] = dict(reversed(list(payload["payload"].items())))

    second = client.post(
        "/v1/notifications",
        json=payload,
        headers=headers,
    )

    assert second.status_code == 200, second.text

    assert first.json()["id"] == second.json()["id"]


@pytest.mark.integration
def test_concurrent_duplicate_requests(client):
    headers = create_headers()
    payload = create_payload()

    number_of_requests = 10

    barrier = Barrier(
        number_of_requests,
        timeout=10,
    )

    def send_request():
        barrier.wait()

        return client.post(
            "/v1/notifications",
            json=payload,
            headers=headers,
        )

    with ThreadPoolExecutor(
        max_workers=number_of_requests,
    ) as executor:
        futures = [executor.submit(send_request) for _ in range(number_of_requests)]

        responses = [future.result() for future in futures]

    status_codes = [response.status_code for response in responses]

    assert status_codes.count(202) == 1, status_codes
    assert status_codes.count(200) == 9, status_codes

    notification_ids = {response.json()["id"] for response in responses}

    assert len(notification_ids) == 1


@pytest.mark.integration
def test_concurrent_conflicting_requests(client):
    headers = create_headers()
    barrier = Barrier(2, timeout=10)

    first_payload = create_payload()
    second_payload = create_payload()

    second_payload["payload"]["body"] = "Different message"

    def send_request(payload):
        barrier.wait()

        return client.post(
            "/v1/notifications",
            json=payload,
            headers=headers,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(
            send_request,
            first_payload,
        )

        second = executor.submit(
            send_request,
            second_payload,
        )

        responses = [
            first.result(),
            second.result(),
        ]

    status_codes = sorted(response.status_code for response in responses)

    assert status_codes == [202, 409], status_codes
