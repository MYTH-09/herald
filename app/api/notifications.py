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
from app.core.db import AsyncSessionLocal
from app.core.hashing import compute_request_hash
from app.core.models import DeliveryAttempt, Notification, Outbox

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
        status="accepted",
    )

    outbox = Outbox(
        notification_id=notification_id,
        published_at=None,
    )

    async with AsyncSessionLocal() as session:
        try:
            # Insert the notification
            session.add(notification)
            await session.flush()

            # Insert the outbox record
            session.add(outbox)

            # Commit both records atomically
            await session.commit()

        except IntegrityError as exc:
            await session.rollback()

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

            if existing.request_hash != request_hash:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        "Idempotency key has already been used with a different request"
                    ),
                ) from exc

            response.status_code = status.HTTP_200_OK

            return NotificationResponse(id=existing.id)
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
                DeliveryAttempt.created_at,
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


@router.post(
    "/{id}/retry",
    response_model=NotificationResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def retry_notification(id: uuid.UUID):
    async with AsyncSessionLocal() as session:
        async with session.begin():
            query = select(Notification).where(Notification.id == id).with_for_update()

            result = await session.execute(query)
            notification = result.scalar_one_or_none()

            if notification is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Notification not found",
                )

            if notification.status != "dead":
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Only dead notifications can be retried",
                )

            notification.status = "accepted"
            notification.attempts = 0
            notification.delivered_at = None

            outbox = Outbox(
                notification_id=notification.id,
                published_at=None,
            )

            session.add(outbox)

    return NotificationResponse(id=id)
