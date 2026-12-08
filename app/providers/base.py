from dataclasses import dataclass
from typing import Literal

ProviderOutcome = Literal[
    "success",
    "retryable_error",
    "permanent_error",
    "timeout",
]


@dataclass(frozen=True)
class ProviderResult:
    outcome: ProviderOutcome
    latency_ms: int
    error: str | None = None
