import pytest

from app.providers.registry import (
    build_registry,
    get_providers,
)


@pytest.mark.parametrize(
    "channel,expected_names",
    [
        (
            "email",
            ["email_primary", "email_secondary"],
        ),
        (
            "sms",
            ["sms_primary", "sms_secondary"],
        ),
        (
            "push",
            ["push_primary"],
        ),
    ],
)
def test_provider_order(channel, expected_names):
    providers = get_providers(channel)

    assert [provider.name for provider in providers] == expected_names

    assert all(provider.channel == channel for provider in providers)


def test_unsupported_channel():
    assert get_providers("webhook") == []


def test_provider_list_is_copied():
    providers = get_providers("email")

    providers.clear()

    assert len(get_providers("email")) == 2


def test_duplicate_provider_names(monkeypatch):
    monkeypatch.setattr(
        "app.providers.registry.PROVIDER_CONFIG",
        {
            "email": [{"name": "duplicate"}],
            "sms": [{"name": "duplicate"}],
        },
    )

    with pytest.raises(
        ValueError,
        match="Duplicate provider name",
    ):
        build_registry()


def test_empty_provider_configuration(monkeypatch):
    monkeypatch.setattr(
        "app.providers.registry.PROVIDER_CONFIG",
        {
            "email": [],
        },
    )

    with pytest.raises(
        ValueError,
        match="No providers configured",
    ):
        build_registry()
