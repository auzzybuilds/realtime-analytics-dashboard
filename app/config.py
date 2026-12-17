"""Environment-driven settings shared by the generator, aggregator, and API."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return float(raw)


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return int(raw)


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    stream_key: str = "events:web"
    consumer_group: str = "aggregators"
    consumer_name: str = "aggregator-1"
    metrics_prefix: str = "metrics:web"
    recent_key: str = "events:web:recent"
    metrics_ttl_seconds: int = 900
    window_default: int = 60
    window_max: int = 900
    events_per_second: float = 25.0
    run_seconds: float = 0.0
    stream_maxlen: int = 50_000
    recent_events_limit: int = 50

    @property
    def seconds_key(self) -> str:
        return f"{self.metrics_prefix}:seconds"

    @property
    def totals_key(self) -> str:
        return f"{self.metrics_prefix}:totals"

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            redis_url=os.getenv("REDIS_URL", cls.redis_url),
            stream_key=os.getenv("STREAM_KEY", cls.stream_key),
            consumer_group=os.getenv("CONSUMER_GROUP", cls.consumer_group),
            consumer_name=os.getenv("CONSUMER_NAME", cls.consumer_name),
            metrics_prefix=os.getenv("METRICS_PREFIX", cls.metrics_prefix),
            recent_key=os.getenv("RECENT_KEY", cls.recent_key),
            metrics_ttl_seconds=_int_env("METRICS_TTL_SECONDS", cls.metrics_ttl_seconds),
            window_default=_int_env("WINDOW_DEFAULT", cls.window_default),
            window_max=_int_env("WINDOW_MAX", cls.window_max),
            events_per_second=_float_env("EVENTS_PER_SECOND", cls.events_per_second),
            run_seconds=_float_env("RUN_SECONDS", cls.run_seconds),
            stream_maxlen=_int_env("STREAM_MAXLEN", cls.stream_maxlen),
            recent_events_limit=_int_env("RECENT_EVENTS_LIMIT", cls.recent_events_limit),
        )
