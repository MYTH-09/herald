from typing import Literal

from app.providers.base import ProviderOutcome

DeliveryAction = Literal[
    "complete",
    "retry",
    "dead",
]


def classify_outcome(
    outcome: ProviderOutcome,
) -> DeliveryAction:
    match outcome:
        case "success":
            return "complete"

        case "retryable_error" | "timeout" | "circuit_open":
            return "retry"

        case "permanent_error":
            return "dead"

        case _:
            raise ValueError(f"Unknown provider outcome: {outcome}")
