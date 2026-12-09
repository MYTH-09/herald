import random

from app.core.config import BASE_SECONDS, CAP_SECONDS


def calculate_backoff(attempt: int) -> float:
    if attempt < 1:
        raise ValueError("Attempt must be at least 1")

    upper_bound = min(
        CAP_SECONDS,
        BASE_SECONDS * 2**attempt,
    )

    return random.uniform(0, upper_bound)
