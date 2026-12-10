from typing import Annotated

from fastapi import APIRouter, Query
from sqlalchemy import func, select

from app.api.schemas import (
    DeadLetterListResponse,
    DeadLetterResponse,
)
from app.core.db import AsyncSessionLocal
from app.core.models import Notification

router = APIRouter(
    prefix="/v1/dead-letters",
    tags=["Dead Letters"],
)


@router.get("", response_model=DeadLetterListResponse)
async def list_dead_letters(
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    async with AsyncSessionLocal() as session:
        count_query = (
            select(func.count())
            .select_from(Notification)
            .where(Notification.status == "dead")
        )

        total = await session.scalar(count_query)

        query = (
            select(Notification)
            .where(Notification.status == "dead")
            .order_by(
                Notification.created_at.desc(),
                Notification.id.desc(),
            )
            .limit(limit)
            .offset(offset)
        )

        result = await session.execute(query)
        notifications = result.scalars().all()

        return DeadLetterListResponse(
            items=[
                DeadLetterResponse.model_validate(notification)
                for notification in notifications
            ],
            total=total or 0,
            limit=limit,
            offset=offset,
        )
