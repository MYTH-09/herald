import pytest

from app.core.config import BASE_SECONDS, CAP_SECONDS
from app.worker.backoff import calculate_backoff


@pytest.mark.parametrize(
    "attempt",
    [1, 2, 3, 4, 5, 10, 20],
)
def test_backoff_never_exceeds_upper_bound(attempt):
    upper_bound = min(
        CAP_SECONDS,
        BASE_SECONDS * 2**attempt,
    )

    for _ in range(100):
        delay = calculate_backoff(attempt)

        assert 0 <= delay <= upper_bound


def test_backoff_varies_between_calls():
    delays = [calculate_backoff(3) for _ in range(100)]

    assert len(set(delays)) > 1


def test_backoff_respects_cap():
    for _ in range(100):
        delay = calculate_backoff(20)

        assert 0 <= delay <= CAP_SECONDS


def test_backoff_uses_full_jitter(monkeypatch):
    def fake_uniform(lower, upper):
        assert lower == 0
        assert upper == 8.0

        return 4.0

    monkeypatch.setattr(
        "app.worker.backoff.random.uniform",
        fake_uniform,
    )

    assert calculate_backoff(3) == 4.0


@pytest.mark.parametrize("attempt", [0, -1])
def test_invalid_attempt_raises_error(attempt):
    with pytest.raises(ValueError):
        calculate_backoff(attempt)
