import asyncio
import uuid

import pytest
from redis.asyncio import Redis

from app.core.config import (
    REDIS_URL,
    SUCCESSFUL_SENDS_HASH,
)
from app.providers.fake_email import FakeEmailProvider


@pytest.fixture
async def provider_redis(monkeypatch):
    client = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
    )

    monkeypatch.setattr(
        "app.providers.fake_email.redis_client",
        client,
    )

    try:
        yield client
    finally:
        await client.aclose()


@pytest.mark.integration
async def test_provider_duplicate_requests(provider_redis):
    provider = FakeEmailProvider(
        name=f"test_{uuid.uuid4()}",
        failure_rate=0,
        latency_ms=0,
    )

    key = str(uuid.uuid4())

    try:
        for _ in range(3):
            result = await provider.send(
                payload={},
                idempotency_key=key,
            )

            assert result.outcome == "success"

        count = await provider_redis.hget(
            SUCCESSFUL_SENDS_HASH,
            key,
        )

        assert count == "1"

    finally:
        await provider_redis.hdel(
            SUCCESSFUL_SENDS_HASH,
            key,
        )


@pytest.mark.integration
async def test_concurrent_provider_requests(provider_redis):
    provider = FakeEmailProvider(
        name=f"test_{uuid.uuid4()}",
        failure_rate=0,
        latency_ms=100,
    )

    key = str(uuid.uuid4())

    try:
        results = await asyncio.gather(
            *[
                provider.send(
                    payload={},
                    idempotency_key=key,
                )
                for _ in range(10)
            ]
        )

        assert all(result.outcome == "success" for result in results)

        count = await provider_redis.hget(
            SUCCESSFUL_SENDS_HASH,
            key,
        )

        assert count == "1"

    finally:
        await provider_redis.hdel(
            SUCCESSFUL_SENDS_HASH,
            key,
        )


@pytest.mark.integration
async def test_failed_delivery_does_not_reserve_key(
    provider_redis,
):
    provider = FakeEmailProvider(
        name=f"test_{uuid.uuid4()}",
        failure_rate=1,
        latency_ms=0,
    )

    key = str(uuid.uuid4())

    try:
        result = await provider.send(
            payload={},
            idempotency_key=key,
        )

        assert result.outcome == "retryable_error"

        count = await provider_redis.hget(
            SUCCESSFUL_SENDS_HASH,
            key,
        )

        assert count is None

        await provider_redis.hset(
            provider.config_key,
            "failure_rate",
            "0",
        )

        result = await provider.send(
            payload={},
            idempotency_key=key,
        )

        assert result.outcome == "success"

        count = await provider_redis.hget(
            SUCCESSFUL_SENDS_HASH,
            key,
        )

        assert count == "1"

    finally:
        await provider_redis.hdel(
            SUCCESSFUL_SENDS_HASH,
            key,
        )

        await provider_redis.delete(
            provider.config_key,
        )
