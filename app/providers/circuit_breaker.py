import uuid
from collections.abc import Callable
from dataclasses import dataclass

from app.core.config import (
    BREAKER_COOLDOWN_MS,
    BREAKER_FAILURE_THRESHOLD,
    BREAKER_PROBE_TIMEOUT_MS,
    BREAKER_WINDOW_MS,
    PROVIDER_CONFIG_PREFIX,
)
from app.core.redis import redis_client
from app.providers.base import ProviderOutcome
from app.providers.breaker_scripts import (
    ALLOW_SCRIPT,
    RECORD_RESULT_SCRIPT,
    SNAPSHOT_SCRIPT,
)


@dataclass(frozen=True)
class BreakerPermit:
    allowed: bool
    generation: int
    probe_token: str | None = None


@dataclass(frozen=True)
class BreakerSnapshot:
    state: str
    generation: int
    opened_at_ms: int | None
    failure_count: int
    cooldown_remaining_ms: int
    probe_in_flight: bool
    probe_remaining_ms: int


class CircuitBreaker:
    def __init__(
        self,
        provider_name: str,
        failure_threshold: int = BREAKER_FAILURE_THRESHOLD,
        window_ms: int = BREAKER_WINDOW_MS,
        cooldown_ms: int = BREAKER_COOLDOWN_MS,
        probe_timeout_ms: int = BREAKER_PROBE_TIMEOUT_MS,
        clock: Callable[[], int] | None = None,
    ):
        if (
            min(
                failure_threshold,
                window_ms,
                cooldown_ms,
                probe_timeout_ms,
            )
            <= 0
        ):
            raise ValueError("Breaker parameters must be positive")

        self.provider_name = provider_name

        self.state_key = f"{PROVIDER_CONFIG_PREFIX}:{provider_name}:breaker"

        self.failures_key = f"{self.state_key}:failures"

        self.failure_threshold = failure_threshold
        self.window_ms = window_ms
        self.cooldown_ms = cooldown_ms
        self.probe_timeout_ms = probe_timeout_ms

        self.clock = clock

    def _clock_argument(self) -> str:
        if self.clock is None:
            return ""

        return str(self.clock())

    async def allow(self) -> BreakerPermit:
        token = uuid.uuid4().hex

        result = await redis_client.eval(
            ALLOW_SCRIPT,
            1,
            self.state_key,
            self._clock_argument(),
            self.cooldown_ms,
            self.probe_timeout_ms,
            token,
        )

        allowed, generation, probe_token = result

        return BreakerPermit(
            allowed=bool(allowed),
            generation=int(generation),
            probe_token=probe_token or None,
        )

    async def _record(
        self,
        permit: BreakerPermit,
        outcome: str,
    ) -> bool:
        if not permit.allowed:
            return False

        result = await redis_client.eval(
            RECORD_RESULT_SCRIPT,
            2,
            self.state_key,
            self.failures_key,
            self._clock_argument(),
            self.failure_threshold,
            self.window_ms,
            permit.generation,
            permit.probe_token or "",
            outcome,
            uuid.uuid4().hex,
        )

        return bool(result)

    async def record_success(
        self,
        permit: BreakerPermit,
    ) -> bool:
        return await self._record(
            permit,
            "success",
        )

    async def record_failure(
        self,
        permit: BreakerPermit,
    ) -> bool:
        return await self._record(
            permit,
            "failure",
        )

    async def record_outcome(
        self,
        permit: BreakerPermit,
        outcome: ProviderOutcome,
    ) -> bool:
        match outcome:
            case "retryable_error" | "timeout":
                return await self.record_failure(permit)

            case "success":
                return await self.record_success(permit)

            case "permanent_error":
                if permit.probe_token is not None:
                    return await self.record_success(permit)

                return False

            case "circuit_open":
                return False

            case _:
                raise ValueError(f"Unknown provider outcome: {outcome}")

    async def get_state(self) -> str:
        state = await redis_client.hget(
            self.state_key,
            "state",
        )

        return state or "closed"

    async def get_snapshot(self) -> BreakerSnapshot:
        result = await redis_client.eval(
            SNAPSHOT_SCRIPT,
            2,
            self.state_key,
            self.failures_key,
            self._clock_argument(),
            self.window_ms,
            self.cooldown_ms,
        )

        (
            state,
            generation,
            opened_at,
            failure_count,
            cooldown_remaining,
            probe_in_flight,
            probe_remaining,
        ) = result

        return BreakerSnapshot(
            state=state,
            generation=int(generation),
            opened_at_ms=(int(opened_at) if opened_at else None),
            failure_count=int(failure_count),
            cooldown_remaining_ms=int(cooldown_remaining),
            probe_in_flight=bool(probe_in_flight),
            probe_remaining_ms=int(probe_remaining),
        )
