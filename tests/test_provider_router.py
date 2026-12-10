import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core.models import Notification
from app.providers.base import ProviderResult
from app.providers.circuit_breaker import BreakerPermit
from app.providers.router import ProviderRouter


@pytest.fixture
def notification():
    return Notification(
        id=uuid.uuid4(),
        client_id="router_test",
        idempotency_key=str(uuid.uuid4()),
        request_hash=uuid.uuid4().hex,
        user_id="test_user",
        channel="email",
        priority="normal",
        payload={
            "to": "test@example.com",
            "subject": "Router Test",
            "body": "Testing provider failover",
        },
        status="sending",
        attempts=1,
    )


@pytest.fixture
def setup_router(monkeypatch):
    def setup(
        primary_outcome="success",
        secondary_outcome="success",
        primary_allowed=True,
        secondary_allowed=True,
    ):
        providers = [
            SimpleNamespace(
                name="email_primary",
                channel="email",
            ),
            SimpleNamespace(
                name="email_secondary",
                channel="email",
            ),
        ]

        outcomes = {
            "email_primary": primary_outcome,
            "email_secondary": secondary_outcome,
        }

        permissions = {
            "email_primary": primary_allowed,
            "email_secondary": secondary_allowed,
        }

        breakers = {}

        for provider in providers:
            permit = BreakerPermit(
                allowed=permissions[provider.name],
                generation=0,
            )

            breakers[provider.name] = SimpleNamespace(
                allow=AsyncMock(return_value=permit),
                record_outcome=AsyncMock(return_value=True),
            )

        async def execute(
            provider,
            notification,
            idempotency_key,
        ):
            return ProviderResult(
                outcome=outcomes[provider.name],
                latency_ms=10,
            )

        execution_mock = AsyncMock(side_effect=execute)

        monkeypatch.setattr(
            "app.providers.router.get_providers",
            lambda channel: providers,
        )

        monkeypatch.setattr(
            "app.providers.router.CircuitBreaker",
            lambda name: breakers[name],
        )

        monkeypatch.setattr(
            "app.providers.router.send_with_timeout",
            execution_mock,
        )

        recorder = AsyncMock()

        return execution_mock, recorder, breakers

    return setup


@pytest.mark.parametrize(
    "primary,secondary,primary_allowed,secondary_allowed,expected,calls,rows",
    [
        (
            "success",
            "success",
            True,
            True,
            "success",
            1,
            1,
        ),
        (
            "retryable_error",
            "success",
            True,
            True,
            "success",
            2,
            2,
        ),
        (
            "timeout",
            "success",
            True,
            True,
            "success",
            2,
            2,
        ),
        (
            "permanent_error",
            "success",
            True,
            True,
            "permanent_error",
            1,
            1,
        ),
        (
            "success",
            "success",
            False,
            True,
            "success",
            1,
            2,
        ),
        (
            "success",
            "success",
            False,
            False,
            "circuit_open",
            0,
            2,
        ),
        (
            "retryable_error",
            "timeout",
            True,
            True,
            "timeout",
            2,
            2,
        ),
        (
            "retryable_error",
            "permanent_error",
            True,
            True,
            "permanent_error",
            2,
            2,
        ),
    ],
)
async def test_failover_policy(
    notification,
    setup_router,
    primary,
    secondary,
    primary_allowed,
    secondary_allowed,
    expected,
    calls,
    rows,
):
    execution, recorder, _ = setup_router(
        primary_outcome=primary,
        secondary_outcome=secondary,
        primary_allowed=primary_allowed,
        secondary_allowed=secondary_allowed,
    )

    router = ProviderRouter()

    result = await router.route(
        notification=notification,
        record_attempt=recorder,
    )

    assert result.outcome == expected
    assert execution.await_count == calls
    assert recorder.await_count == rows

    assert notification.attempts == 1

    for call in execution.await_args_list:
        assert call.kwargs["idempotency_key"] == str(notification.id)


async def test_open_circuit_is_recorded(
    notification,
    setup_router,
):
    execution, recorder, breakers = setup_router(
        primary_allowed=False,
        secondary_outcome="success",
    )

    router = ProviderRouter()

    result = await router.route(
        notification=notification,
        record_attempt=recorder,
    )

    attempts = [call.args[0] for call in recorder.await_args_list]

    assert result.provider_name == "email_secondary"

    assert attempts[0].provider_name == "email_primary"
    assert attempts[0].result.outcome == "circuit_open"
    assert attempts[0].result.latency_ms == 0

    assert attempts[1].provider_name == "email_secondary"
    assert attempts[1].result.outcome == "success"

    assert execution.await_count == 1

    breakers["email_primary"].record_outcome.assert_not_awaited()


async def test_breaker_receives_provider_outcome(
    notification,
    setup_router,
):
    _, recorder, breakers = setup_router(
        primary_outcome="timeout",
        secondary_outcome="success",
    )

    router = ProviderRouter()

    await router.route(
        notification=notification,
        record_attempt=recorder,
    )

    primary = breakers["email_primary"]
    secondary = breakers["email_secondary"]

    primary.record_outcome.assert_awaited_once_with(
        primary.allow.return_value,
        "timeout",
    )

    secondary.record_outcome.assert_awaited_once_with(
        secondary.allow.return_value,
        "success",
    )


async def test_no_provider_configured(
    notification,
    monkeypatch,
):
    monkeypatch.setattr(
        "app.providers.router.get_providers",
        lambda channel: [],
    )

    recorder = AsyncMock()

    router = ProviderRouter()

    result = await router.route(
        notification=notification,
        record_attempt=recorder,
    )

    assert result.outcome == "permanent_error"
    assert result.provider_name == "unconfigured"

    recorder.assert_awaited_once()


async def test_attempt_saved_before_failover(
    notification,
    setup_router,
):
    execution, recorder, _ = setup_router(
        primary_outcome="retryable_error",
        secondary_outcome="success",
    )

    original_execute = execution.side_effect

    async def execute(**kwargs):
        provider = kwargs["provider"]

        if provider.name == "email_secondary":
            assert recorder.await_count == 1

            first_attempt = recorder.await_args_list[0].args[0]

            assert first_attempt.provider_name == "email_primary"

        return await original_execute(**kwargs)

    execution.side_effect = execute

    router = ProviderRouter()

    result = await router.route(
        notification=notification,
        record_attempt=recorder,
    )

    assert result.outcome == "success"
    assert recorder.await_count == 2
