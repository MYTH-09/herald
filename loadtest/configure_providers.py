import asyncio
import json
import os

from redis.asyncio import Redis

REDIS_URL = os.getenv(
    "REDIS_URL",
    "redis://localhost:6379/0",
)

PROVIDERS = [
    "email_primary",
    "email_secondary",
    "sms_primary",
    "sms_secondary",
    "push_primary",
]

BENCHMARK_CONFIG = {
    "latency_ms": "1",
    "failure_rate": "0.0",
    "permanent_rate": "0.0",
    "outage": "0",
}


async def configure_providers():
    redis = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )

    try:
        await redis.ping()

        print("Connected to Redis.\n")

        for provider in PROVIDERS:
            prefix = f"herald:provider:{provider}"

            # Remove previous circuit breaker state.
            await redis.delete(
                f"{prefix}:breaker",
                f"{prefix}:breaker:failures",
            )

            # Apply benchmark configuration.
            await redis.hset(
                f"{prefix}:config",
                mapping=BENCHMARK_CONFIG,
            )

            config = await redis.hgetall(f"{prefix}:config")

            for key, value in BENCHMARK_CONFIG.items():
                if config.get(key) != value:
                    raise RuntimeError(f"Configuration mismatch: {provider}, {key}")

            print(f"Provider: {provider}")
            print(json.dumps(config, indent=2))
            print()

        print("All providers configured successfully.")

    finally:
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(configure_providers())
