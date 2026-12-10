import asyncio
import logging
import time

from redis.exceptions import RedisError

from app.core.config import (
    DELAYED_KEY,
    SCHEDULER_BATCH_SIZE,
    SCHEDULER_ERROR_INTERVAL,
    SCHEDULER_POLL_INTERVAL,
    STREAM_NAME,
)
from app.core.redis import redis_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


PUBLISH_RETRY_SCRIPT = """
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])

if not score or tonumber(score) ~= tonumber(ARGV[2]) then
    return 0
end

redis.call(
    'XADD',
    KEYS[2],
    '*',
    'notification_id',
    ARGV[1]
)

redis.call('ZREM', KEYS[1], ARGV[1])

return 1
"""


async def publish_due_notifications() -> int:
    now = time.time()

    due_notifications = await redis_client.zrangebyscore(
        DELAYED_KEY,
        0,
        now,
        start=0,
        num=SCHEDULER_BATCH_SIZE,
        withscores=True,
    )

    published_count = 0

    for notification_id, score in due_notifications:
        published = await redis_client.eval(
            PUBLISH_RETRY_SCRIPT,
            2,
            DELAYED_KEY,
            STREAM_NAME,
            notification_id,
            score,
        )

        if published:
            published_count += 1

            logger.info(
                "notification_id=%s | retry published",
                notification_id,
            )

    return published_count


async def main():
    logger.info("Retry scheduler started")

    try:
        while True:
            try:
                published_count = await publish_due_notifications()

                if published_count:
                    logger.info(
                        "Published %s retry notification(s)",
                        published_count,
                    )

                await asyncio.sleep(SCHEDULER_POLL_INTERVAL)

            except RedisError as exc:
                logger.warning(
                    "Retry scheduling failed: %s",
                    exc,
                )

                await asyncio.sleep(SCHEDULER_ERROR_INTERVAL)

            except Exception:
                logger.exception("Unexpected scheduler error")

                await asyncio.sleep(SCHEDULER_ERROR_INTERVAL)

    finally:
        await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
