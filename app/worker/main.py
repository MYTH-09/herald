import asyncio
import logging
import socket
import uuid
from datetime import UTC, datetime
import time

from redis.exceptions import ResponseError
from sqlalchemy import select, update

from app.core.config import (
    CONSUMER_GROUP,
    DELAYED_KEY,
    MAX_ATTEMPTS,
    STREAM_NAME,
)
from app.core.db import AsyncSessionLocal, engine
from app.core.models import DeliveryAttempt, Notification
from app.core.redis import redis_client
from app.providers.execution import send_with_timeout
from app.providers.fake_email import FakeEmailProvider
from app.worker.classification import classify_outcome
from app.worker.backoff import calculate_backoff


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

CONSUMER_NAME = socket.gethostname()

provider = FakeEmailProvider(
    name="email_primary",
    failure_rate=0.0,
    latency_ms=100,
)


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


async def claim_notification(notification_id: uuid.UUID):
    async with AsyncSessionLocal() as session:
        async with session.begin():
            lock_query = (
                select(Notification.id)
                .where(Notification.id == notification_id)
                .with_for_update()
            )

            await session.execute(lock_query)

            query = (
                update(Notification)
                .where(
                    Notification.id == notification_id,
                    Notification.status.in_(["queued", "retrying"]),
                )
                .values(
                    status="sending",
                    attempts=Notification.attempts + 1,
                )
                .returning(Notification)
            )

            result = await session.execute(query)
            notification = result.scalar_one_or_none()

        return notification



async def process_message(message_id: str, fields: dict):
    notification_id = uuid.UUID(fields["notification_id"])

    # 1. Claim the notification atomically
    notification = await claim_notification(notification_id)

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
    result = await send_with_timeout(
        provider=provider,
        payload=notification.payload,
        idempotency_key=str(notification.id),
    )

    action = classify_outcome(result.outcome)

    # 3. Record the result in PostgreSQL
    async with AsyncSessionLocal() as session:
        attempt = DeliveryAttempt(
            notification_id=notification.id,
            attempt_no=notification.attempts,
            provider=provider.name,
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
        provider.name,
        result.outcome,
        new_status,
        result.latency_ms,
    )



async def main():
    try:
        await create_consumer_group()

        logger.info("Worker started: %s", CONSUMER_NAME)

        while True:
            messages = await redis_client.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},
                count=10,
                block=2000,
            )

            for _, entries in messages:
                for message_id, fields in entries:
                    try:
                        await process_message(message_id, fields)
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
