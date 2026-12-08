import asyncio
import logging
from datetime import UTC, datetime

from redis.exceptions import RedisError
from sqlalchemy import select, update

from app.core.config import (
    OUTBOX_BATCH_SIZE,
    OUTBOX_ERROR_INTERVAL,
    OUTBOX_POLL_INTERVAL,
    STREAM_NAME,
)
from app.core.db import AsyncSessionLocal, engine
from app.core.models import Notification, Outbox
from app.core.redis import redis_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


async def publish_batch() -> int:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            query = (
                select(Outbox)
                .where(Outbox.published_at.is_(None))
                .order_by(Outbox.id)
                .limit(OUTBOX_BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )

            result = await session.execute(query)
            rows = result.scalars().all()

            if not rows:
                return 0

            for row in rows:
                # Update and lock the notification before publishing.
                notification_query = (
                    update(Notification)
                    .where(
                        Notification.id == row.notification_id,
                        Notification.status == "accepted",
                    )
                    .values(status="queued")
                )

                await session.execute(notification_query)

                # Publish the notification ID to Redis.
                await asyncio.wait_for(
                    redis_client.xadd(
                        STREAM_NAME,
                        {"notification_id": str(row.notification_id)},
                    ),
                    timeout=5.0,
                )

                # Mark the outbox record as published.
                row.published_at = datetime.now(UTC)

            published_count = len(rows)

        # The transaction has committed successfully here.
        return published_count


async def main():
    logger.info("Outbox relay started")

    try:
        while True:
            try:
                published_count = await publish_batch()

                if published_count == 0:
                    await asyncio.sleep(OUTBOX_POLL_INTERVAL)
                else:
                    logger.info(
                        "Published %s notification(s)",
                        published_count,
                    )

            except (RedisError, TimeoutError) as exc:
                logger.warning(
                    "Redis publishing failed: %s. Retrying in %s second(s)",
                    exc,
                    OUTBOX_ERROR_INTERVAL,
                )

                await asyncio.sleep(OUTBOX_ERROR_INTERVAL)

            except Exception:
                logger.exception("Unexpected outbox relay error")

                await asyncio.sleep(OUTBOX_ERROR_INTERVAL)

    finally:
        await redis_client.aclose()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
