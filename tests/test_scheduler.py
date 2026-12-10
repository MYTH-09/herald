from unittest.mock import AsyncMock

from app.core.config import (
    DELAYED_KEY,
    SCHEDULER_BATCH_SIZE,
    STREAM_NAME,
)
from app.scheduler.main import (
    PUBLISH_RETRY_SCRIPT,
    publish_due_notifications,
)


async def test_scheduler_publishes_due_notification(monkeypatch):
    mock_redis = AsyncMock()

    mock_redis.zrangebyscore.return_value = [
        ("notification_123", 1000.5),
    ]

    mock_redis.eval.return_value = 1

    monkeypatch.setattr(
        "app.scheduler.main.redis_client",
        mock_redis,
    )

    monkeypatch.setattr(
        "app.scheduler.main.time.time",
        lambda: 1001.0,
    )

    count = await publish_due_notifications()

    assert count == 1

    mock_redis.zrangebyscore.assert_awaited_once_with(
        DELAYED_KEY,
        0,
        1001.0,
        start=0,
        num=SCHEDULER_BATCH_SIZE,
        withscores=True,
    )

    mock_redis.eval.assert_awaited_once_with(
        PUBLISH_RETRY_SCRIPT,
        2,
        DELAYED_KEY,
        STREAM_NAME,
        "notification_123",
        1000.5,
    )


async def test_scheduler_does_nothing_when_no_retries_due(
    monkeypatch,
):
    mock_redis = AsyncMock()
    mock_redis.zrangebyscore.return_value = []

    monkeypatch.setattr(
        "app.scheduler.main.redis_client",
        mock_redis,
    )

    count = await publish_due_notifications()

    assert count == 0
    mock_redis.eval.assert_not_awaited()


async def test_scheduler_skips_already_processed_retry(
    monkeypatch,
):
    mock_redis = AsyncMock()

    mock_redis.zrangebyscore.return_value = [
        ("notification_123", 1000.5),
    ]

    mock_redis.eval.return_value = 0

    monkeypatch.setattr(
        "app.scheduler.main.redis_client",
        mock_redis,
    )

    count = await publish_due_notifications()

    assert count == 0


async def test_scheduler_publishes_multiple_notifications(
    monkeypatch,
):
    mock_redis = AsyncMock()

    mock_redis.zrangebyscore.return_value = [
        ("notification_1", 1000.1),
        ("notification_2", 1000.2),
        ("notification_3", 1000.3),
    ]

    mock_redis.eval.return_value = 1

    monkeypatch.setattr(
        "app.scheduler.main.redis_client",
        mock_redis,
    )

    count = await publish_due_notifications()

    assert count == 3
    assert mock_redis.eval.await_count == 3
