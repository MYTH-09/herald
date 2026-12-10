from unittest.mock import AsyncMock

import pytest

from app.providers.circuit_breaker import (
    BreakerPermit,
    CircuitBreaker,
)


@pytest.mark.parametrize(
    "outcome,expected",
    [
        ("success", "success"),
        ("retryable_error", "failure"),
        ("timeout", "failure"),
        ("permanent_error", None),
        ("circuit_open", None),
    ],
)
async def test_outcome_classification(
    monkeypatch,
    outcome,
    expected,
):
    breaker = CircuitBreaker("test_provider")

    permit = BreakerPermit(
        allowed=True,
        generation=0,
    )

    success_mock = AsyncMock(return_value=True)
    failure_mock = AsyncMock(return_value=True)

    monkeypatch.setattr(
        breaker,
        "record_success",
        success_mock,
    )

    monkeypatch.setattr(
        breaker,
        "record_failure",
        failure_mock,
    )

    await breaker.record_outcome(
        permit,
        outcome,
    )

    if expected == "success":
        success_mock.assert_awaited_once_with(permit)
        failure_mock.assert_not_awaited()

    elif expected == "failure":
        failure_mock.assert_awaited_once_with(permit)
        success_mock.assert_not_awaited()

    else:
        success_mock.assert_not_awaited()
        failure_mock.assert_not_awaited()


async def test_permanent_error_during_probe(
    monkeypatch,
):
    breaker = CircuitBreaker("test_provider")

    permit = BreakerPermit(
        allowed=True,
        generation=2,
        probe_token="probe_token",
    )

    success_mock = AsyncMock(return_value=True)

    monkeypatch.setattr(
        breaker,
        "record_success",
        success_mock,
    )

    await breaker.record_outcome(
        permit,
        "permanent_error",
    )

    success_mock.assert_awaited_once_with(permit)


async def test_denied_permit_is_ignored(
    monkeypatch,
):
    redis_mock = AsyncMock()

    monkeypatch.setattr(
        "app.providers.circuit_breaker.redis_client",
        redis_mock,
    )

    breaker = CircuitBreaker("test_provider")

    permit = BreakerPermit(
        allowed=False,
        generation=1,
    )

    result = await breaker.record_failure(permit)

    assert result is False

    redis_mock.eval.assert_not_awaited()


def test_invalid_threshold():
    with pytest.raises(ValueError):
        CircuitBreaker(
            "test_provider",
            failure_threshold=0,
        )
