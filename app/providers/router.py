from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from app.core.models import Notification
from app.providers.base import ProviderOutcome, ProviderResult
from app.providers.circuit_breaker import CircuitBreaker
from app.providers.execution import send_with_timeout
from app.providers.registry import get_providers


@dataclass(frozen=True)
class ProviderAttempt:
    provider_name: str
    result: ProviderResult


@dataclass(frozen=True)
class RoutingResult:
    outcome: ProviderOutcome
    provider_name: str


AttemptRecorder = Callable[
    [ProviderAttempt],
    Awaitable[None],
]


class ProviderRouter:
    async def route(
        self,
        notification: Notification,
        record_attempt: AttemptRecorder,
    ) -> RoutingResult:
        providers = get_providers(notification.channel)

        if not providers:
            result = ProviderResult(
                outcome="permanent_error",
                latency_ms=0,
                error=(f"No provider configured for channel {notification.channel}"),
            )

            await record_attempt(
                ProviderAttempt(
                    provider_name="unconfigured",
                    result=result,
                )
            )

            return RoutingResult(
                outcome=result.outcome,
                provider_name="unconfigured",
            )

        last_result = None

        for provider in providers:
            breaker = CircuitBreaker(provider.name)

            permit = await breaker.allow()

            if not permit.allowed:
                result = ProviderResult(
                    outcome="circuit_open",
                    latency_ms=0,
                    error="Provider circuit is open",
                )
            else:
                result = await send_with_timeout(
                    provider=provider,
                    notification=notification,
                    idempotency_key=str(notification.id),
                )

                await breaker.record_outcome(
                    permit,
                    result.outcome,
                )

            await record_attempt(
                ProviderAttempt(
                    provider_name=provider.name,
                    result=result,
                )
            )

            last_result = RoutingResult(
                outcome=result.outcome,
                provider_name=provider.name,
            )

            if result.outcome in {
                "success",
                "permanent_error",
            }:
                return last_result

        # All providers failed or were skipped.
        assert last_result is not None

        return last_result
