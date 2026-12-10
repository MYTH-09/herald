import asyncio
import uuid

import pytest
from redis.asyncio import Redis

from app.core.config import (
    REDIS_URL,
    SUCCESSFUL_SENDS_HASH,
)
from app.core.models import Notification
from app.providers.fake import FakeProvider


@pytest.fixture
async def redis_connection(monkeypatch):
    connection = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
    )

    monkeypatch.setattr(
        "app.providers.fake.redis_client",
        connection,
    )

    try:
        yield connection
    finally:
        await connection.aclose()


@pytest.fixture
def notification():
    return Notification(
        id=uuid.uuid4(),
        client_id="multiple_provider_test",
        idempotency_key=str(uuid.uuid4()),
        request_hash=uuid.uuid4().hex,
        user_id="test_user",
        channel="email",
        priority="normal",
        payload={
            "to": "test@example.com",
            "subject": "Provider Test",
            "body": "Testing multiple providers",
        },
        status="sending",
        attempts=1,
    )


@pytest.fixture
async def providers(redis_connection, notification):
    suffix = uuid.uuid4().hex

    primary = FakeProvider(
        name=f"test_primary_{suffix}",
        channel="email",
        latency_ms=0,
    )

    secondary = FakeProvider(
        name=f"test_secondary_{suffix}",
        channel="email",
        latency_ms=0,
    )

    try:
        yield primary, secondary
    finally:
        await redis_connection.delete(
            primary.config_key,
            secondary.config_key,
            primary.received_keys,
            secondary.received_keys,
        )

        await redis_connection.hdel(
            SUCCESSFUL_SENDS_HASH,
            str(notification.id),
        )


@pytest.mark.integration
async def test_provider_configuration_is_independent(
    redis_connection,
    notification,
    providers,
):
    primary, secondary = providers
    key = str(notification.id)

    await redis_connection.hset(
        primary.config_key,
        mapping={"outage": 1},
    )

    primary_result = await primary.send(
        notification=notification,
        idempotency_key=key,
    )

    secondary_result = await secondary.send(
        notification=notification,
        idempotency_key=key,
    )

    assert primary_result.outcome == "retryable_error"
    assert secondary_result.outcome == "success"

    assert (
        await redis_connection.hget(
            primary.received_keys,
            key,
        )
        is None
    )

    assert (
        await redis_connection.hget(
            secondary.received_keys,
            key,
        )
        == "1"
    )


@pytest.mark.integration
async def test_idempotency_is_provider_specific(
    redis_connection,
    notification,
    providers,
):
    primary, secondary = providers
    key = str(notification.id)

    results = await asyncio.gather(
        *[
            primary.send(
                notification=notification,
                idempotency_key=key,
            )
            for _ in range(10)
        ]
    )

    assert all(result.outcome == "success" for result in results)

    assert (
        await redis_connection.hget(
            primary.received_keys,
            key,
        )
        == "1"
    )

    assert (
        await redis_connection.hget(
            SUCCESSFUL_SENDS_HASH,
            key,
        )
        == "1"
    )

    result = await secondary.send(
        notification=notification,
        idempotency_key=key,
    )

    assert result.outcome == "success"

    assert (
        await redis_connection.hget(
            secondary.received_keys,
            key,
        )
        == "1"
    )

    assert (
        await redis_connection.hget(
            SUCCESSFUL_SENDS_HASH,
            key,
        )
        == "2"
    )
