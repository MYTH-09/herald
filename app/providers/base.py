from dataclasses import dataclass
from typing import Literal, Protocol

from app.core.models import Notification

ProviderChannel = Literal[
    "email",
    "sms",
    "push",
    "webhook",
]

ProviderOutcome = Literal[
    "success",
    "retryable_error",
    "permanent_error",
    "timeout",
    "circuit_open",
]


@dataclass(frozen=True)
class ProviderResult:
    outcome: ProviderOutcome
    latency_ms: int
    error: str | None = None


class Provider(Protocol):
    name: str
    channel: ProviderChannel

    async def send(
        self,
        notification: Notification,
        idempotency_key: str,
    ) -> ProviderResult: ...
