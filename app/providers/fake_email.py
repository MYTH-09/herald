import asyncio
import random
import time

from app.core.config import SUCCESSFUL_SENDS_HASH
from app.core.redis import redis_client
from app.providers.base import ProviderResult


class FakeEmailProvider:
    def __init__(
        self,
        name: str = "fake_email",
        failure_rate: float = 0.0,
        latency_ms: int = 100,
    ):
        if not 0.0 <= failure_rate <= 1.0:
            raise ValueError("failure_rate must be between 0 and 1")

        if latency_ms < 0:
            raise ValueError("latency_ms cannot be negative")

        self.name = name
        self.failure_rate = failure_rate
        self.latency_ms = latency_ms

    async def send(
        self,
        payload: dict,
        idempotency_key: str,
    ) -> ProviderResult:
        start = time.perf_counter()

        # Simulate network latency
        await asyncio.sleep(self.latency_ms / 1000)

        # Simulate provider failures
        if random.random() < self.failure_rate:
            outcome = random.choice(
                [
                    "retryable_error",
                    "permanent_error",
                    "timeout",
                ]
            )

            errors = {
                "retryable_error": "Provider temporarily unavailable",
                "permanent_error": "Invalid recipient",
                "timeout": "Provider request timed out",
            }

            return ProviderResult(
                outcome=outcome,
                error=errors[outcome],
                latency_ms=int((time.perf_counter() - start) * 1000),
            )

        # Record successful simulated delivery
        await redis_client.hincrby(
            SUCCESSFUL_SENDS_HASH,
            idempotency_key,
            1,
        )

        return ProviderResult(
            outcome="success",
            latency_ms=int((time.perf_counter() - start) * 1000),
        )
