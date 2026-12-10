import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.core.config import DATABASE_URL
from app.core.models import Notification, Outbox

BASE_URL = os.getenv(
    "TEST_BASE_URL",
    "http://localhost:8000",
)


@pytest.fixture
def client():
    with httpx.Client(
        base_url=BASE_URL,
        timeout=10.0,
    ) as http_client:
        yield http_client


@pytest.fixture
async def db_session_factory():
    engine = create_async_engine(DATABASE_URL)

    factory = sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    try:
        yield factory
    finally:
        await engine.dispose()


@pytest.fixture
async def create_test_notification(db_session_factory):
    created_ids = []

    async def create(status="dead", attempts=5):
        notification_id = uuid.uuid4()

        notification = Notification(
            id=notification_id,
            client_id="dlq_test",
            idempotency_key=str(uuid.uuid4()),
            request_hash=uuid.uuid4().hex,
            user_id="test_user",
            channel="email",
            priority="normal",
            payload={"to": "test@example.com"},
            status=status,
            attempts=attempts,
        )

        async with db_session_factory() as session:
            session.add(notification)
            await session.commit()

        created_ids.append(notification_id)

        return notification_id

    yield create

    # Only remove synthetic notifications that have
    # not entered the asynchronous delivery pipeline.
    async with db_session_factory() as session:
        await session.execute(
            delete(Notification)
            .where(Notification.id.in_(created_ids))
            .where(~Notification.id.in_(select(Outbox.notification_id)))
        )

        await session.commit()


@pytest.mark.integration
async def test_dead_letter_pagination(
    client,
    create_test_notification,
):
    for _ in range(3):
        await create_test_notification()

    response = client.get(
        "/v1/dead-letters",
        params={"limit": 2, "offset": 0},
    )

    assert response.status_code == 200

    data = response.json()

    assert len(data["items"]) == 2
    assert data["total"] >= 3
    assert data["limit"] == 2
    assert data["offset"] == 0

    assert all(item["status"] == "dead" for item in data["items"])


@pytest.mark.integration
@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 101},
        {"offset": -1},
    ],
)
def test_invalid_pagination(client, params):
    response = client.get(
        "/v1/dead-letters",
        params=params,
    )

    assert response.status_code == 422


@pytest.mark.integration
def test_retry_unknown_notification(client):
    notification_id = uuid.uuid4()

    response = client.post(f"/v1/notifications/{notification_id}/retry")

    assert response.status_code == 404


@pytest.mark.integration
@pytest.mark.parametrize(
    "notification_status",
    [
        "accepted",
        "queued",
        "sending",
        "retrying",
        "delivered",
    ],
)
async def test_retry_non_dead_notification(
    client,
    create_test_notification,
    notification_status,
):
    notification_id = await create_test_notification(
        status=notification_status,
    )

    response = client.post(f"/v1/notifications/{notification_id}/retry")

    assert response.status_code == 409


@pytest.mark.integration
async def test_retry_creates_outbox_row(
    client,
    create_test_notification,
    db_session_factory,
):
    notification_id = await create_test_notification()

    response = client.post(f"/v1/notifications/{notification_id}/retry")

    assert response.status_code == 202
    assert response.json()["id"] == str(notification_id)

    async with db_session_factory() as session:
        query = (
            select(func.count())
            .select_from(Outbox)
            .where(Outbox.notification_id == notification_id)
        )

        count = await session.scalar(query)

        assert count == 1


@pytest.mark.integration
async def test_concurrent_retry_requests(
    create_test_notification,
    db_session_factory,
):
    notification_id = await create_test_notification()

    def retry():
        with httpx.Client(
            base_url=BASE_URL,
            timeout=10.0,
        ) as client:
            response = client.post(f"/v1/notifications/{notification_id}/retry")

            return response.status_code

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(retry)
        second = executor.submit(retry)

        codes = sorted([first.result(), second.result()])

    assert codes == [202, 409]

    async with db_session_factory() as session:
        query = (
            select(func.count())
            .select_from(Outbox)
            .where(Outbox.notification_id == notification_id)
        )

        count = await session.scalar(query)

        assert count == 1
