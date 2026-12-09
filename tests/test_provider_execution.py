import asyncio

import pytest

from app.providers.base import ProviderResult
from app.providers.execution import send_with_timeout


class StubProvider:
    def __init__(self, delay=0):
        self.delay = delay

    async def send(self, payload, idempotency_key):
        await asyncio.sleep(self.delay)

        return ProviderResult(
            outcome="success",
            latency_ms=int(self.delay * 1000),
        )


@pytest.mark.asyncio
async def test_provider_completes_before_timeout():
    provider = StubProvider(delay=0)

    result = await send_with_timeout(
        provider=provider,
        payload={},
        idempotency_key="test_success",
    )

    assert result.outcome == "success"


@pytest.mark.asyncio
async def test_provider_timeout(monkeypatch):
    monkeypatch.setattr(
        "app.providers.execution.PROVIDER_TIMEOUT_SECONDS",
        0.05,
    )

    provider = StubProvider(delay=1)

    result = await send_with_timeout(
        provider=provider,
        payload={},
        idempotency_key="test_timeout",
    )

    assert result.outcome == "timeout"
    assert result.error is not None
    assert result.latency_ms >= 0
