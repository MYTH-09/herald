import asyncio
import time

from app.core.config import PROVIDER_TIMEOUT_SECONDS
from app.core.models import Notification
from app.providers.base import Provider, ProviderResult


async def send_with_timeout(
    provider: Provider,
    notification: Notification,
    idempotency_key: str,
) -> ProviderResult:
    start = time.perf_counter()

    try:
        return await asyncio.wait_for(
            provider.send(
                notification=notification,
                idempotency_key=idempotency_key,
            ),
            timeout=PROVIDER_TIMEOUT_SECONDS,
        )

    except TimeoutError:
        latency_ms = int((time.perf_counter() - start) * 1000)

        return ProviderResult(
            outcome="timeout",
            latency_ms=latency_ms,
            error=(f"Provider timed out after {PROVIDER_TIMEOUT_SECONDS} seconds"),
        )
