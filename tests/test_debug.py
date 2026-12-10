from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from redis.exceptions import ConnectionError

from app.api.main import app
from app.providers.circuit_breaker import BreakerSnapshot


@pytest.fixture
async def client():
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as connection:
        yield connection


async def test_debug_returns_all_providers(
    client,
    monkeypatch,
):
    snapshot = BreakerSnapshot(
        state="closed",
        generation=0,
        opened_at_ms=None,
        failure_count=0,
        cooldown_remaining_ms=0,
        probe_in_flight=False,
        probe_remaining_ms=0,
    )

    snapshot_mock = AsyncMock(return_value=snapshot)

    monkeypatch.setattr(
        "app.providers.circuit_breaker.CircuitBreaker.get_snapshot",
        snapshot_mock,
    )

    response = await client.get("/debug/providers")

    assert response.status_code == 200

    providers = response.json()

    assert len(providers) == 5

    assert {provider["name"] for provider in providers} == {
        "email_primary",
        "email_secondary",
        "sms_primary",
        "sms_secondary",
        "push_primary",
    }

    assert all(provider["state"] == "closed" for provider in providers)

    assert snapshot_mock.await_count == 5


async def test_debug_redis_unavailable(
    client,
    monkeypatch,
):
    snapshot_mock = AsyncMock(side_effect=ConnectionError("Redis unavailable"))

    monkeypatch.setattr(
        "app.providers.circuit_breaker.CircuitBreaker.get_snapshot",
        snapshot_mock,
    )

    response = await client.get("/debug/providers")

    assert response.status_code == 503

    assert response.json() == {"detail": "Provider breaker state unavailable"}
