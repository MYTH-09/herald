import uuid
from unittest.mock import AsyncMock

import pytest

from app.core.models import Notification
from app.providers.base import (
    Provider,
    ProviderChannel,
    ProviderResult,
)
from app.providers.execution import send_with_timeout
from app.providers.fake import FakeProvider


def create_notification(
    channel="email",
) -> Notification:
    return Notification(
        id=uuid.uuid4(),
        client_id="interface_test",
        idempotency_key=str(uuid.uuid4()),
        request_hash=uuid.uuid4().hex,
        user_id="test_user",
        channel=channel,
        priority="normal",
        payload={
            "to": "test@example.com",
            "subject": "Test",
            "body": "Provider interface test",
        },
        status="sending",
        attempts=1,
    )


def test_provider_name_and_channel():
    provider = FakeProvider(
        name="email_primary",
        channel="email",
    )

    assert provider.name == "email_primary"
    assert provider.channel == "email"


@pytest.mark.asyncio
async def test_provider_rejects_unsupported_channel(
    monkeypatch,
):
    redis_mock = AsyncMock()

    monkeypatch.setattr(
        "app.providers.fake.redis_client",
        redis_mock,
    )

    provider = FakeProvider(
        name="email_primary",
        channel="email",
    )

    notification = create_notification(
        channel="sms",
    )

    result = await provider.send(
        notification=notification,
        idempotency_key=str(notification.id),
    )

    assert result.outcome == "permanent_error"

    # Unsupported notifications should not
    # reach the simulated delivery operation.
    redis_mock.eval.assert_not_awaited()
    redis_mock.hget.assert_not_awaited()


@pytest.mark.asyncio
async def test_execution_passes_notification():
    class TestProvider:
        name = "test_provider"
        channel: ProviderChannel = "email"

        def __init__(self):
            self.send = AsyncMock(
                return_value=ProviderResult(
                    outcome="success",
                    latency_ms=10,
                )
            )

    concrete_provider = TestProvider()
    provider: Provider = concrete_provider

    notification = create_notification()

    result = await send_with_timeout(
        provider=provider,
        notification=notification,
        idempotency_key=str(notification.id),
    )

    assert result.outcome == "success"

    concrete_provider.send.assert_awaited_once_with(
        notification=notification,
        idempotency_key=str(notification.id),
    )


def test_circuit_open_result():
    result = ProviderResult(
        outcome="circuit_open",
        latency_ms=0,
        error="Provider circuit is open",
    )

    assert result.outcome == "circuit_open"
    assert result.latency_ms == 0
