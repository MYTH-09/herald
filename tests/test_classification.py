import pytest

from app.worker.classification import classify_outcome


@pytest.mark.parametrize(
    "outcome, expected_action",
    [
        ("success", "complete"),
        ("retryable_error", "retry"),
        ("timeout", "retry"),
        ("permanent_error", "dead"),
        ("circuit_open", "retry"),
    ],
)
def test_classify_outcome(outcome, expected_action):
    assert classify_outcome(outcome) == expected_action


def test_unknown_outcome_raises_error():
    with pytest.raises(ValueError):
        classify_outcome("unknown")
