import asyncio
import logging
import socket
import time
import uuid
from datetime import UTC, datetime

from redis.exceptions import ResponseError
from sqlalchemy import select, update

from app.core.config import (
    CONSUMER_GROUP,
    DELAYED_KEY,
    MAX_ATTEMPTS,
    REAPER_POLL_INTERVAL,
    STREAM_NAME,
)
from app.core.db import AsyncSessionLocal, engine
from app.core.models import DeliveryAttempt, Notification
from app.core.redis import redis_client
from app.providers.base import ProviderResult
from app.providers.execution import send_with_timeout
from app.providers.registry import get_providers
from app.worker.backoff import calculate_backoff
from app.worker.classification import classify_outcome
from app.worker.reaper import reclaim_messages

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

CONSUMER_NAME = socket.gethostname()


async def create_consumer_group():
    try:
        await redis_client.xgroup_create(
            name=STREAM_NAME,
            groupname=CONSUMER_GROUP,
            id="0",
            mkstream=True,
        )

        logger.info("Consumer group created: %s", CONSUMER_GROUP)

    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def claim_notification(
    notification_id: uuid.UUID,
    reclaimed: bool = False,
):
    async with AsyncSessionLocal() as session:
        async with session.begin():
            lock_query = (
                select(Notification)
                .where(Notification.id == notification_id)
                .with_for_update()
            )

            result = await session.execute(lock_query)
            notification = result.scalar_one_or_none()

            if notification is None:
                return None

            allowed_statuses = {"queued", "retrying"}

            if reclaimed:
                allowed_statuses.add("sending")

            if notification.status not in allowed_statuses:
                return None

            if notification.attempts >= MAX_ATTEMPTS:
                notification.status = "dead"
                return None

            notification.status = "sending"
            notification.attempts += 1

        return notification


async def process_message(
    message_id: str,
    fields: dict,
    reclaimed: bool = False,
):
    notification_id = uuid.UUID(fields["notification_id"])

    notification = await claim_notification(
        notification_id,
        reclaimed=reclaimed,
    )

    if notification is None:
        await redis_client.xack(
            STREAM_NAME,
            CONSUMER_GROUP,
            message_id,
        )

        logger.info(
            "notification_id=%s | skipped",
            notification_id,
        )
        return

    # 2. Call the provider

    providers = get_providers(notification.channel)

    if not providers:
        provider_name = "unconfigured"

        result = ProviderResult(
            outcome="permanent_error",
            latency_ms=0,
            error=(f"No provider configured for channel {notification.channel}"),
        )
    else:
        provider = providers[0]
        provider_name = provider.name

        result = await send_with_timeout(
            provider=provider,
            notification=notification,
            idempotency_key=str(notification.id),
        )

    action = classify_outcome(result.outcome)

    # 3. Record the result in PostgreSQL
    async with AsyncSessionLocal() as session:
        attempt = DeliveryAttempt(
            notification_id=notification.id,
            attempt_no=notification.attempts,
            provider=provider_name,
            outcome=result.outcome,
            error=result.error,
            latency_ms=result.latency_ms,
        )

        session.add(attempt)
        await session.flush()

        if action == "complete":
            new_status = "delivered"
            delivered_at = datetime.now(UTC)

        elif action == "retry":
            delivered_at = None

            if notification.attempts >= MAX_ATTEMPTS:
                new_status = "dead"
            else:
                new_status = "retrying"

        else:
            new_status = "dead"
            delivered_at = None

        query = (
            update(Notification)
            .where(Notification.id == notification.id)
            .values(
                status=new_status,
                delivered_at=delivered_at,
            )
        )

        await session.execute(query)
        await session.commit()

    # 4. Schedule retry if eligible
    if new_status == "retrying":
        delay = calculate_backoff(notification.attempts)
        retry_at = time.time() + delay

        await redis_client.zadd(
            DELAYED_KEY,
            {
                str(notification.id): retry_at,
            },
        )

        logger.info(
            "notification_id=%s | retry_in=%.3fs | retry_at=%.3f",
            notification.id,
            delay,
            retry_at,
        )

    # 5. Acknowledge only after persistence and scheduling
    await redis_client.xack(
        STREAM_NAME,
        CONSUMER_GROUP,
        message_id,
    )

    logger.info(
        "notification_id=%s | attempt=%s | provider=%s | "
        "outcome=%s | status=%s | latency=%sms",
        notification.id,
        notification.attempts,
        provider_name,
        result.outcome,
        new_status,
        result.latency_ms,
    )


async def main():
    try:
        await create_consumer_group()

        logger.info("Worker started: %s", CONSUMER_NAME)

        reaper_cursor = "0-0"
        next_reaper_run = 0.0

        while True:
            # Periodically recover abandoned messages.
            if time.monotonic() >= next_reaper_run:
                try:
                    reaper_cursor, reclaimed_messages = await reclaim_messages(
                        consumer_name=CONSUMER_NAME,
                        cursor=reaper_cursor,
                    )

                    for message_id, fields in reclaimed_messages:
                        try:
                            await process_message(
                                message_id,
                                fields,
                                reclaimed=True,
                            )

                        except Exception:
                            logger.exception(
                                "Reclaimed message processing failed: %s",
                                message_id,
                            )

                except Exception:
                    logger.exception("Reaper execution failed")

                next_reaper_run = time.monotonic() + REAPER_POLL_INTERVAL

            # Continue processing new messages.
            messages = await redis_client.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},
                count=1,
                block=1000,
            )

            for _, entries in messages:
                for message_id, fields in entries:
                    try:
                        await process_message(
                            message_id,
                            fields,
                        )

                    except Exception:
                        logger.exception(
                            "notification_id=%s | message_id=%s | processing failed",
                            fields.get("notification_id"),
                            message_id,
                        )

    finally:
        await redis_client.aclose()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
