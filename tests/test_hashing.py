import pytest

from app.core.hashing import compute_request_hash


def create_request():
    return {
        "user_id": "user_101",
        "channel": "email",
        "priority": "normal",
        "template": None,
        "payload": {
            "to": "user@example.com",
            "subject": "Welcome",
        },
    }


def test_same_request_produces_same_hash():
    request = create_request()

    first = compute_request_hash(**request)
    second = compute_request_hash(**request)

    assert first == second
    assert len(first) == 64


def test_payload_key_order_does_not_change_hash():
    first = create_request()
    second = create_request()

    second["payload"] = {
        "subject": "Welcome",
        "to": "user@example.com",
    }

    assert compute_request_hash(**first) == compute_request_hash(**second)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("user_id", "user_102"),
        ("channel", "sms"),
        ("priority", "high"),
        ("template", "welcome"),
        ("payload", {"subject": "Goodbye"}),
    ],
)
def test_different_request_produces_different_hash(
    field,
    value,
):
    first = create_request()
    second = create_request()

    second[field] = value

    assert compute_request_hash(**first) != compute_request_hash(**second)


def test_nested_payload_key_order_does_not_change_hash():
    first = create_request()
    second = create_request()

    first["payload"] = {
        "metadata": {"a": 1, "b": 2},
    }

    second["payload"] = {
        "metadata": {"b": 2, "a": 1},
    }

    assert compute_request_hash(**first) == compute_request_hash(**second)
