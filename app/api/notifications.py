import uuid
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Response, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.api.schemas import (
    DeliveryAttemptResponse,
    NotificationRequest,
    NotificationResponse,
    NotificationStatusResponse,
)
from app.core.config import STREAM_NAME
from app.core.db import AsyncSessionLocal
from app.core.hashing import compute_request_hash
from app.core.models import DeliveryAttempt, Notification
from app.core.redis import redis_client

router = APIRouter(
    prefix="/v1/notifications",
    tags=["Notifications"],
)


@router.post(
    "",
    response_model=NotificationResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={200: {"model": NotificationResponse}},
)
async def create_notification(
    request: NotificationRequest,
    response: Response,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    client_id: Annotated[str, Header(alias="X-Client-Id")] = "default",
):
    notification_id = uuid.uuid4()

    request_hash = compute_request_hash(
        user_id=request.user_id,
        channel=request.channel,
        priority=request.priority,
        template=request.template,
        payload=request.payload,
    )

    notification = Notification(
        id=notification_id,
        client_id=client_id,
        idempotency_key=idempotency_key,
        request_hash=request_hash,
        user_id=request.user_id,
        channel=request.channel,
        priority=request.priority,
        template=request.template,
        payload=request.payload,
        status="queued",
    )

    async with AsyncSessionLocal() as session:
        session.add(notification)

        try:
            await session.commit()

        except IntegrityError as exc:
            await session.rollback()

            # Handle only unique constraint violations
            if getattr(exc.orig, "sqlstate", None) != "23505":
                raise

            query = select(Notification).where(
                Notification.client_id == client_id,
                Notification.idempotency_key == idempotency_key,
            )

            result = await session.execute(query)
            existing = result.scalar_one_or_none()

            if existing is None:
                raise

            response.status_code = status.HTTP_200_OK

            return NotificationResponse(id=existing.id)

    await redis_client.xadd(
        STREAM_NAME,
        {"notification_id": str(notification_id)},
    )

    return NotificationResponse(id=notification_id)


@router.get(
    "/{id}",
    response_model=NotificationStatusResponse,
)
async def get_notification(id: uuid.UUID):
    async with AsyncSessionLocal() as session:
        notification = await session.get(Notification, id)

        if notification is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Notification not found",
            )

        query = (
            select(DeliveryAttempt)
            .where(DeliveryAttempt.notification_id == id)
            .order_by(
                DeliveryAttempt.attempt_no,
                DeliveryAttempt.id,
            )
        )

        result = await session.execute(query)
        delivery_attempts = result.scalars().all()

        return NotificationStatusResponse(
            id=notification.id,
            status=notification.status,
            attempts=notification.attempts,
            delivered_at=notification.delivered_at,
            delivery_attempts=[
                DeliveryAttemptResponse.model_validate(attempt)
                for attempt in delivery_attempts
            ],
        )
