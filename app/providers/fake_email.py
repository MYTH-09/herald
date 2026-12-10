import asyncio
import logging
import random
import time
from dataclasses import dataclass

from app.core.config import (
    PROVIDER_CONFIG_PREFIX,
    SUCCESSFUL_SENDS_HASH,
)
from app.core.models import Notification
from app.core.redis import redis_client
from app.providers.base import (
    ProviderChannel,
    ProviderResult,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ProviderSettings:
    failure_rate: float = 0.0
    permanent_rate: float = 0.0
    latency_ms: int = 100
    outage: bool = False

    def __post_init__(self):
        if not 0.0 <= self.failure_rate <= 1.0:
            raise ValueError("failure_rate must be between 0 and 1")

        if not 0.0 <= self.permanent_rate <= 1.0:
            raise ValueError("permanent_rate must be between 0 and 1")

        if self.latency_ms < 0:
            raise ValueError("latency_ms cannot be negative")


class FakeEmailProvider:
    channel: ProviderChannel = "email"

    def __init__(
        self,
        name: str = "fake_email",
        failure_rate: float = 0.0,
        latency_ms: int = 100,
        permanent_rate: float = 0.0,
        outage: bool = False,
    ):
        self.name = name

        self.config_key = f"{PROVIDER_CONFIG_PREFIX}:{self.name}:config"

        self.defaults = ProviderSettings(
            failure_rate=failure_rate,
            permanent_rate=permanent_rate,
            latency_ms=latency_ms,
            outage=outage,
        )

    async def get_settings(self) -> ProviderSettings:
        config = await redis_client.hgetall(self.config_key)

        return ProviderSettings(
            failure_rate=float(
                config.get(
                    "failure_rate",
                    self.defaults.failure_rate,
                )
            ),
            permanent_rate=float(
                config.get(
                    "permanent_rate",
                    self.defaults.permanent_rate,
                )
            ),
            latency_ms=int(
                config.get(
                    "latency_ms",
                    self.defaults.latency_ms,
                )
            ),
            outage=(
                config.get(
                    "outage",
                    "1" if self.defaults.outage else "0",
                )
                == "1"
            ),
        )

    async def send(
        self,
        notification: Notification,
        idempotency_key: str,
    ) -> ProviderResult:
        start = time.perf_counter()

        def elapsed_ms():
            return int((time.perf_counter() - start) * 1000)

        if notification.channel != self.channel:
            return ProviderResult(
                outcome="permanent_error",
                latency_ms=elapsed_ms(),
                error=(
                    f"Provider {self.name} does not support channel"
                    f"{notification.channel}"
                ),
            )

        existing = await redis_client.hget(
            SUCCESSFUL_SENDS_HASH,
            idempotency_key,
        )

        if existing is not None:
            logger.info(
                "Provider idempotency hit | notification_id=%s",
                idempotency_key,
            )

            return ProviderResult(
                outcome="success",
                latency_ms=elapsed_ms(),
            )

        settings = await self.get_settings()

        await asyncio.sleep(settings.latency_ms / 1000)

        if settings.outage:
            return ProviderResult(
                outcome="retryable_error",
                error="Provider is unavailable",
                latency_ms=elapsed_ms(),
            )

        if random.random() < settings.permanent_rate:
            return ProviderResult(
                outcome="permanent_error",
                error="Invalid recipient",
                latency_ms=elapsed_ms(),
            )

        if random.random() < settings.failure_rate:
            return ProviderResult(
                outcome="retryable_error",
                error="Provider temporarily unavailable",
                latency_ms=elapsed_ms(),
            )

        created = await redis_client.hsetnx(
            SUCCESSFUL_SENDS_HASH,
            idempotency_key,
            1,
        )

        if created:
            logger.info(
                "Provider delivery successful | notification_id=%s | recipient=%s",
                notification.id,
                notification.user_id,
            )
        else:
            logger.info(
                "Provider duplicate prevented | notification_id=%s",
                idempotency_key,
            )

        return ProviderResult(
            outcome="success",
            latency_ms=elapsed_ms(),
        )
