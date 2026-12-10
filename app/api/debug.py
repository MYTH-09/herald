import asyncio
from dataclasses import asdict

from fastapi import APIRouter, HTTPException
from redis.exceptions import RedisError

from app.api.schemas import ProviderDebugResponse
from app.providers.circuit_breaker import CircuitBreaker
from app.providers.registry import get_all_providers

router = APIRouter(
    prefix="/debug",
    tags=["Debug"],
)


@router.get(
    "/providers",
    response_model=list[ProviderDebugResponse],
)
async def get_provider_states():
    providers = get_all_providers()

    breakers = [CircuitBreaker(provider.name) for provider in providers]

    try:
        snapshots = await asyncio.gather(
            *[breaker.get_snapshot() for breaker in breakers]
        )
    except RedisError as exc:
        raise HTTPException(
            status_code=503,
            detail="Provider breaker state unavailable",
        ) from exc

    return [
        ProviderDebugResponse(
            name=provider.name,
            channel=provider.channel,
            **asdict(snapshot),
        )
        for provider, snapshot in zip(
            providers,
            snapshots,
            strict=True,
        )
    ]
