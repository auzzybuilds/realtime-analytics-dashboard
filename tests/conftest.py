from __future__ import annotations

import os
import uuid

import pytest
from redis import Redis

from app.config import Settings

TEST_REDIS_URL = (
    os.getenv("TEST_REDIS_URL")
    or os.getenv("REDIS_URL")
    or "redis://localhost:6379/15"
)


@pytest.fixture
def redis_url() -> str:
    return TEST_REDIS_URL


@pytest.fixture
def redis_client(redis_url: str):
    client = Redis.from_url(redis_url, decode_responses=True)
    try:
        client.ping()
    except Exception as exc:  # pragma: no cover - setup failure path
        pytest.fail(f"Redis test server is not reachable at {redis_url}: {exc}")
    client.flushdb()
    yield client
    client.flushdb()
    client.close()


@pytest.fixture
def settings(redis_url: str) -> Settings:
    prefix = f"test:{uuid.uuid4().hex[:8]}"
    return Settings(
        redis_url=redis_url,
        stream_key=f"{prefix}:events",
        consumer_group=f"{prefix}:group",
        consumer_name="test-consumer",
        metrics_prefix=f"{prefix}:metrics",
        recent_key=f"{prefix}:recent",
        window_default=60,
        window_max=900,
    )
