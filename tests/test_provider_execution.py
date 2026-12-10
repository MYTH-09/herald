import asyncio
import uuid

import pytest

from app.core.models import Notification
from app.providers.base import ProviderChannel, ProviderResult
from app.providers.execution import send_with_timeout


class StubProvider:
    name: str = "stub_provider"
    channel: ProviderChannel = "email"

    def __init__(self, delay=0):
        self.delay = delay

    async def send(
        self,
        notification: Notification,
        idempotency_key: str,
    ) -> ProviderResult:
        await asyncio.sleep(self.delay)

        return ProviderResult(
            outcome="success",
            latency_ms=int(self.delay * 1000),
        )


@pytest.fixture
def notification():
    return Notification(
        id=uuid.uuid4(),
        client_id="test_client",
        idempotency_key=str(uuid.uuid4()),
        request_hash=uuid.uuid4().hex,
        user_id="test_user",
        channel="email",
        priority="normal",
        payload={
            "to": "test@example.com",
            "subject": "Test",
            "body": "Testing provider execution",
        },
        status="sending",
        attempts=1,
    )


@pytest.mark.asyncio
async def test_provider_completes_before_timeout(notification):
    provider = StubProvider(delay=0)

    result = await send_with_timeout(
        provider=provider,
        notification=notification,
        idempotency_key=str(notification.id),
    )

    assert result.outcome == "success"


@pytest.mark.asyncio
async def test_provider_timeout(monkeypatch, notification):
    monkeypatch.setattr(
        "app.providers.execution.PROVIDER_TIMEOUT_SECONDS",
        0.05,
    )

    provider = StubProvider(delay=1)

    result = await send_with_timeout(
        provider=provider,
        notification=notification,
        idempotency_key=str(notification.id),
    )

    assert result.outcome == "timeout"
    assert result.error is not None
    assert result.latency_ms >= 0
