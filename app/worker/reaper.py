import logging

from app.core.config import (
    CONSUMER_GROUP,
    REAPER_BATCH_SIZE,
    STREAM_NAME,
    VISIBILITY_TIMEOUT_MS,
)
from app.core.redis import redis_client

logger = logging.getLogger(__name__)


async def reclaim_messages(
    consumer_name: str,
    cursor: str = "0-0",
):
    result = await redis_client.xautoclaim(
        name=STREAM_NAME,
        groupname=CONSUMER_GROUP,
        consumername=consumer_name,
        min_idle_time=VISIBILITY_TIMEOUT_MS,
        start_id=cursor,
        count=REAPER_BATCH_SIZE,
    )

    next_cursor = result[0]
    messages = result[1]
    deleted_ids = result[2]

    if deleted_ids:
        logger.warning(
            "Pending stream entries were deleted: %s",
            deleted_ids,
        )

    for message_id, fields in messages:
        logger.info(
            "Reclaimed message_id=%s | notification_id=%s",
            message_id,
            fields.get("notification_id"),
        )

    return next_cursor, messages
