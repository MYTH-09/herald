import asyncio
import uuid

import pytest
from redis.asyncio import Redis

from app.core.config import REDIS_URL
from app.providers.circuit_breaker import CircuitBreaker

pytestmark = pytest.mark.integration


class FakeClock:
    def __init__(self):
        self.now = 1_000_000

    def __call__(self):
        return self.now

    def advance(self, milliseconds):
        self.now += milliseconds


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
async def redis_connection(monkeypatch):
    connection = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
    )

    monkeypatch.setattr(
        "app.providers.circuit_breaker.redis_client",
        connection,
    )

    try:
        yield connection
    finally:
        await connection.aclose()


@pytest.fixture
async def breaker(redis_connection, clock):
    instance = CircuitBreaker(
        provider_name=f"test_{uuid.uuid4().hex}",
        failure_threshold=5,
        window_ms=10_000,
        cooldown_ms=5_000,
        probe_timeout_ms=5_000,
        clock=clock,
    )

    try:
        yield instance
    finally:
        await redis_connection.delete(
            instance.state_key,
            instance.failures_key,
        )


async def record_failures(breaker, count):
    for _ in range(count):
        permit = await breaker.allow()

        assert permit.allowed

        recorded = await breaker.record_failure(permit)

        assert recorded


async def open_breaker(breaker):
    await record_failures(breaker, 5)

    assert await breaker.get_state() == "open"


async def test_initial_state_is_closed(breaker):
    assert await breaker.get_state() == "closed"

    permit = await breaker.allow()

    assert permit.allowed
    assert permit.probe_token is None


async def test_opens_after_threshold(breaker):
    await record_failures(breaker, 4)

    assert await breaker.get_state() == "closed"

    await record_failures(breaker, 1)

    assert await breaker.get_state() == "open"


async def test_old_failures_expire(
    breaker,
    clock,
    redis_connection,
):
    await record_failures(breaker, 4)

    clock.advance(10_001)

    await record_failures(breaker, 1)

    assert await breaker.get_state() == "closed"

    assert await redis_connection.zcard(breaker.failures_key) == 1


async def test_open_denies_during_cooldown(
    breaker,
    clock,
):
    await open_breaker(breaker)

    permit = await breaker.allow()

    assert not permit.allowed

    clock.advance(4_999)

    permit = await breaker.allow()

    assert not permit.allowed
    assert await breaker.get_state() == "open"


async def test_half_open_after_cooldown(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    permit = await breaker.allow()

    assert permit.allowed
    assert permit.probe_token is not None

    assert await breaker.get_state() == "half-open"


async def test_only_one_concurrent_probe(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    workers = [
        CircuitBreaker(
            provider_name=breaker.provider_name,
            clock=clock,
        )
        for _ in range(20)
    ]

    permits = await asyncio.gather(*[worker.allow() for worker in workers])

    allowed = [permit for permit in permits if permit.allowed]

    assert len(allowed) == 1

    assert allowed[0].probe_token is not None

    assert await breaker.get_state() == "half-open"


async def test_probe_success_closes_breaker(
    breaker,
    clock,
    redis_connection,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    permit = await breaker.allow()

    assert permit.allowed

    assert await breaker.record_success(permit)

    assert await breaker.get_state() == "closed"

    assert await redis_connection.zcard(breaker.failures_key) == 0

    new_permit = await breaker.allow()

    assert new_permit.allowed
    assert new_permit.probe_token is None


async def test_probe_failure_reopens_breaker(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    permit = await breaker.allow()

    assert permit.allowed

    assert await breaker.record_failure(permit)

    assert await breaker.get_state() == "open"

    denied = await breaker.allow()

    assert not denied.allowed

    clock.advance(4_999)

    denied = await breaker.allow()

    assert not denied.allowed

    clock.advance(1)

    new_probe = await breaker.allow()

    assert new_probe.allowed
    assert new_probe.probe_token is not None


async def test_expired_probe_can_be_replaced(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    old_probe = await breaker.allow()

    assert old_probe.allowed

    clock.advance(5_000)

    new_probe = await breaker.allow()

    assert new_probe.allowed

    assert old_probe.probe_token != new_probe.probe_token

    assert not await breaker.record_success(old_probe)

    assert await breaker.get_state() == "half-open"

    assert await breaker.record_success(new_probe)

    assert await breaker.get_state() == "closed"


async def test_expired_probe_result_is_ignored(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    permit = await breaker.allow()

    clock.advance(5_000)

    assert not await breaker.record_success(permit)

    assert await breaker.get_state() == "half-open"


async def test_stale_closed_result_is_ignored(
    breaker,
    clock,
    redis_connection,
):
    old_permit = await breaker.allow()

    await open_breaker(breaker)

    clock.advance(5_000)

    probe = await breaker.allow()

    assert await breaker.record_success(probe)

    assert await breaker.get_state() == "closed"

    assert not await breaker.record_failure(old_permit)

    assert await redis_connection.zcard(breaker.failures_key) == 0


async def test_success_retains_recent_failures(
    breaker,
):
    await record_failures(breaker, 4)

    permit = await breaker.allow()

    await breaker.record_success(permit)

    await record_failures(breaker, 1)

    assert await breaker.get_state() == "open"


async def test_permanent_errors_do_not_open_breaker(
    breaker,
):
    for _ in range(10):
        permit = await breaker.allow()

        assert permit.allowed

        await breaker.record_outcome(
            permit,
            "permanent_error",
        )

    assert await breaker.get_state() == "closed"


async def test_timeout_counts_as_failure(
    breaker,
):
    for _ in range(5):
        permit = await breaker.allow()

        await breaker.record_outcome(
            permit,
            "timeout",
        )

    assert await breaker.get_state() == "open"


async def test_breakers_are_provider_specific(
    breaker,
    clock,
    redis_connection,
):
    secondary = CircuitBreaker(
        provider_name=f"secondary_{uuid.uuid4().hex}",
        clock=clock,
    )

    try:
        await open_breaker(breaker)

        assert await breaker.get_state() == "open"

        assert await secondary.get_state() == "closed"

        permit = await secondary.allow()

        assert permit.allowed

    finally:
        await redis_connection.delete(
            secondary.state_key,
            secondary.failures_key,
        )


async def test_initial_snapshot(breaker):
    snapshot = await breaker.get_snapshot()

    assert snapshot.state == "closed"
    assert snapshot.generation == 0
    assert snapshot.failure_count == 0
    assert snapshot.opened_at_ms is None
    assert snapshot.cooldown_remaining_ms == 0
    assert snapshot.probe_in_flight is False
    assert snapshot.probe_remaining_ms == 0


async def test_snapshot_counts_recent_failures(
    breaker,
    clock,
):
    await record_failures(breaker, 2)

    clock.advance(5_000)

    await record_failures(breaker, 1)

    snapshot = await breaker.get_snapshot()

    assert snapshot.failure_count == 3

    clock.advance(5_001)

    snapshot = await breaker.get_snapshot()

    assert snapshot.failure_count == 1
    assert snapshot.state == "closed"


async def test_open_snapshot_cooldown(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(2_000)

    snapshot = await breaker.get_snapshot()

    assert snapshot.state == "open"
    assert snapshot.cooldown_remaining_ms == 3_000
    assert snapshot.probe_in_flight is False


async def test_snapshot_does_not_acquire_probe(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    snapshot = await breaker.get_snapshot()

    assert snapshot.state == "open"
    assert snapshot.cooldown_remaining_ms == 0
    assert snapshot.probe_in_flight is False

    assert await breaker.get_state() == "open"

    permit = await breaker.allow()

    assert permit.allowed
    assert permit.probe_token is not None


async def test_half_open_snapshot(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    permit = await breaker.allow()

    assert permit.allowed

    clock.advance(1_000)

    snapshot = await breaker.get_snapshot()

    assert snapshot.state == "half-open"
    assert snapshot.probe_in_flight is True
    assert snapshot.probe_remaining_ms == 4_000


async def test_expired_probe_snapshot(
    breaker,
    clock,
):
    await open_breaker(breaker)

    clock.advance(5_000)

    permit = await breaker.allow()

    assert permit.allowed

    clock.advance(5_000)

    snapshot = await breaker.get_snapshot()

    assert snapshot.state == "half-open"
    assert snapshot.probe_in_flight is False
    assert snapshot.probe_remaining_ms == 0
