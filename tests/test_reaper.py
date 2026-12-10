from unittest.mock import AsyncMock

from app.core.config import (
    CONSUMER_GROUP,
    REAPER_BATCH_SIZE,
    STREAM_NAME,
    VISIBILITY_TIMEOUT_MS,
)
from app.worker.reaper import reclaim_messages


async def test_reaper_reclaims_pending_message(monkeypatch):
    mock_redis = AsyncMock()

    messages = [
        (
            "1000-0",
            {"notification_id": "notification_123"},
        )
    ]

    mock_redis.xautoclaim.return_value = [
        "0-0",
        messages,
        [],
    ]

    monkeypatch.setattr(
        "app.worker.reaper.redis_client",
        mock_redis,
    )

    cursor, reclaimed = await reclaim_messages("worker_B")

    assert cursor == "0-0"
    assert reclaimed == messages

    mock_redis.xautoclaim.assert_awaited_once_with(
        name=STREAM_NAME,
        groupname=CONSUMER_GROUP,
        consumername="worker_B",
        min_idle_time=VISIBILITY_TIMEOUT_MS,
        start_id="0-0",
        count=REAPER_BATCH_SIZE,
    )


async def test_reaper_handles_empty_pending_list(monkeypatch):
    mock_redis = AsyncMock()

    mock_redis.xautoclaim.return_value = [
        "0-0",
        [],
        [],
    ]

    monkeypatch.setattr(
        "app.worker.reaper.redis_client",
        mock_redis,
    )

    cursor, messages = await reclaim_messages("worker_B")

    assert cursor == "0-0"
    assert messages == []


async def test_reaper_preserves_scan_cursor(monkeypatch):
    mock_redis = AsyncMock()

    mock_redis.xautoclaim.return_value = [
        "2000-0",
        [],
        [],
    ]

    monkeypatch.setattr(
        "app.worker.reaper.redis_client",
        mock_redis,
    )

    cursor, messages = await reclaim_messages(
        consumer_name="worker_B",
        cursor="1000-0",
    )

    assert cursor == "2000-0"
    assert messages == []

    assert mock_redis.xautoclaim.call_args.kwargs["start_id"] == "1000-0"


async def test_reaper_handles_deleted_entries(monkeypatch):
    mock_redis = AsyncMock()

    mock_redis.xautoclaim.return_value = [
        "0-0",
        [],
        ["1000-0"],
    ]

    monkeypatch.setattr(
        "app.worker.reaper.redis_client",
        mock_redis,
    )

    cursor, messages = await reclaim_messages("worker_B")

    assert cursor == "0-0"
    assert messages == []
