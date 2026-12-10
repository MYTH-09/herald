from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class NotificationRequest(BaseModel):
    user_id: str
    channel: Literal["email", "sms", "push"]
    priority: Literal["high", "normal", "low"] = "normal"
    template: str | None = None
    payload: dict


class NotificationResponse(BaseModel):
    id: UUID


class DeliveryAttemptResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    attempt_no: int
    provider: str
    outcome: str
    error: str | None
    latency_ms: int | None
    created_at: datetime


class NotificationStatusResponse(BaseModel):
    id: UUID
    status: str
    attempts: int
    delivered_at: datetime | None
    delivery_attempts: list[DeliveryAttemptResponse]


class DeadLetterResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    client_id: str
    user_id: str
    channel: str
    priority: str
    status: str
    attempts: int
    created_at: datetime


class DeadLetterListResponse(BaseModel):
    items: list[DeadLetterResponse]
    total: int
    limit: int
    offset: int


class ProviderDebugResponse(BaseModel):
    name: str
    channel: str
    state: Literal["closed", "open", "half-open"]

    generation: int
    failure_count: int

    opened_at_ms: int | None
    cooldown_remaining_ms: int

    probe_in_flight: bool
    probe_remaining_ms: int
