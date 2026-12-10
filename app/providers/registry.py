from typing import cast

from app.core.config import PROVIDER_CONFIG
from app.providers.base import Provider, ProviderChannel
from app.providers.fake import FakeProvider


def build_registry() -> dict[str, list[Provider]]:
    registry: dict[str, list[Provider]] = {}
    registered_names: set[str] = set()

    for channel, configurations in PROVIDER_CONFIG.items():
        if channel not in {"email", "sms", "push"}:
            raise ValueError(f"Unsupported channel: {channel}")

        if not configurations:
            raise ValueError(f"No providers configured for {channel}")

        providers: list[Provider] = []

        for configuration in configurations:
            name = configuration["name"]

            if name in registered_names:
                raise ValueError(f"Duplicate provider name: {name}")

            provider = FakeProvider(
                channel=cast(ProviderChannel, channel),
                **configuration,
            )

            providers.append(provider)
            registered_names.add(name)

        registry[channel] = providers

    return registry


PROVIDER_REGISTRY = build_registry()


def get_providers(channel: str) -> list[Provider]:
    return list(PROVIDER_REGISTRY.get(channel, []))


def get_all_providers() -> list[Provider]:
    return [
        provider for providers in PROVIDER_REGISTRY.values() for provider in providers
    ]
