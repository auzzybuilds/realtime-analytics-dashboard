"""Simulated website clickstream generator.

The generator publishes newline-free event payloads to a Redis Stream at a
controlled average rate. It models baseline traffic plus a short error
incident every 60 seconds so that the error-rate panel has something real to
show.
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import signal
import threading
import time
import uuid
from collections.abc import Iterable

from redis import Redis

from app.config import Settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("generator")

PAGES: tuple[tuple[str, float], ...] = (
    ("/", 0.20),
    ("/docs", 0.16),
    ("/features", 0.14),
    ("/pricing", 0.12),
    ("/blog", 0.11),
    ("/login", 0.08),
    ("/signup", 0.07),
    ("/checkout", 0.06),
    ("/dashboard", 0.06),
)

NORMAL_STATUSES: tuple[tuple[int, float], ...] = (
    (200, 0.910),
    (201, 0.025),
    (204, 0.015),
    (304, 0.020),
    (404, 0.015),
    (429, 0.005),
    (500, 0.010),
)

INCIDENT_STATUSES: tuple[tuple[int, float], ...] = (
    (200, 0.790),
    (201, 0.020),
    (204, 0.010),
    (304, 0.010),
    (404, 0.030),
    (429, 0.050),
    (500, 0.090),
)

COUNTRIES: tuple[tuple[str, float], ...] = (
    ("US", 0.36),
    ("GB", 0.13),
    ("DE", 0.11),
    ("CA", 0.08),
    ("IN", 0.08),
    ("BR", 0.07),
    ("FR", 0.06),
    ("AU", 0.05),
    ("JP", 0.06),
)

DEVICES: tuple[tuple[str, float], ...] = (
    ("desktop", 0.54),
    ("mobile", 0.39),
    ("tablet", 0.07),
)

TICK_SECONDS = 0.2
INCIDENT_CYCLE_SECONDS = 60.0
INCIDENT_START_SECONDS = 22.0
INCIDENT_DURATION_SECONDS = 8.0
BASE_LATENCY_MS = {200: 180.0, 201: 240.0, 204: 120.0, 304: 70.0, 404: 140.0, 429: 300.0, 500: 850.0}


def weighted_choice(rng: random.Random, options: Iterable[tuple[object, float]]) -> object:
    """Pick one option using cumulative weights."""
    items = list(options)
    threshold = rng.random()
    cumulative = 0.0
    for value, weight in items:
        cumulative += weight
        if threshold < cumulative:
            return value
    return items[-1][0]


def in_incident(elapsed_seconds: float) -> bool:
    """Return True during the simulated incident window."""
    phase = elapsed_seconds % INCIDENT_CYCLE_SECONDS
    return (
        INCIDENT_START_SECONDS
        <= phase
        < INCIDENT_START_SECONDS + INCIDENT_DURATION_SECONDS
    )


def generate_event(
    rng: random.Random,
    ts_ms: int,
    incident: bool = False,
) -> dict[str, object]:
    """Create one clickstream event with a realistic shape."""
    page = str(weighted_choice(rng, PAGES))
    status = int(weighted_choice(rng, INCIDENT_STATUSES if incident else NORMAL_STATUSES))
    mean_ms = BASE_LATENCY_MS[status]
    latency_ms = max(5.0, min(5000.0, rng.lognormvariate(math.log(mean_ms), 0.45)))
    if page == "/checkout":
        latency_ms = min(5000.0, latency_ms * 1.35)
    return {
        "event_id": uuid.UUID(int=rng.getrandbits(128), version=4).hex,
        "ts_ms": ts_ms,
        "page": page,
        "status": status,
        "latency_ms": round(latency_ms, 1),
        "country": str(weighted_choice(rng, COUNTRIES)),
        "device": str(weighted_choice(rng, DEVICES)),
    }


def _stream_fields(event: dict[str, object]) -> dict[str, str]:
    return {
        "event_id": str(event["event_id"]),
        "ts_ms": str(event["ts_ms"]),
        "page": str(event["page"]),
        "status": str(event["status"]),
        "latency_ms": str(event["latency_ms"]),
        "country": str(event["country"]),
        "device": str(event["device"]),
    }


def publish_events(
    redis_client: Redis,
    settings: Settings,
    events: Iterable[dict[str, object]],
) -> int:
    """Append a batch of events to the Redis Stream with a cap on length."""
    batch = list(events)
    if not batch:
        return 0
    pipe = redis_client.pipeline(transaction=False)
    for event in batch:
        pipe.xadd(
            settings.stream_key,
            _stream_fields(event),
            maxlen=settings.stream_maxlen,
            approximate=True,
        )
    pipe.execute()
    return len(batch)


def run_generator(
    settings: Settings,
    redis_client: Redis | None = None,
    stop_event: threading.Event | None = None,
    *,
    rng: random.Random | None = None,
) -> int:
    """Publish events until the duration ends or the stop event is set."""
    client = redis_client or Redis.from_url(settings.redis_url, decode_responses=True)
    stop = stop_event or threading.Event()
    generator_rng = rng or random.Random()
    tick = TICK_SECONDS
    per_tick = settings.events_per_second * tick
    target_total = (
        int(round(settings.events_per_second * settings.run_seconds))
        if settings.run_seconds > 0
        else None
    )
    started = time.monotonic()
    next_tick = started
    carry = 0.0
    published = 0
    next_log = started + 10.0
    last_error: Exception | None = None

    logger.info(
        "generator starting stream=%s rate=%.1f/s run_seconds=%s target_events=%s",
        settings.stream_key,
        settings.events_per_second,
        settings.run_seconds or "unlimited",
        target_total if target_total is not None else "unlimited",
    )

    while not stop.is_set():
        now = time.monotonic()
        elapsed = now - started
        if settings.run_seconds > 0 and elapsed >= settings.run_seconds:
            break
        if target_total is not None and published >= target_total:
            break

        carry += per_tick
        count = int(carry)
        carry -= count
        if target_total is not None:
            count = min(count, target_total - published)

        if count > 0:
            ts_ms = int(time.time() * 1000)
            incident = in_incident(elapsed)
            events = [
                generate_event(generator_rng, ts_ms + i, incident=incident)
                for i in range(count)
            ]
            try:
                publish_events(client, settings, events)
                published += count
                last_error = None
            except Exception as exc:  # keep generating if Redis blips
                last_error = exc
                logger.warning("publish failed: %s", exc)

        now = time.monotonic()
        if now >= next_log:
            logger.info(
                "progress events=%d elapsed=%.1fs avg_rate=%.2f/s incident=%s",
                published,
                now - started,
                published / max(now - started, 1e-9),
                in_incident(now - started),
            )
            next_log = now + 10.0

        next_tick += tick
        delay = next_tick - time.monotonic()
        if delay > 0:
            stop.wait(delay)
        elif delay < -2 * tick:
            # Recover pacing after a long stall instead of bursting to catch up.
            next_tick = time.monotonic()

    duration = time.monotonic() - started
    if last_error is not None:
        logger.error("generator stopped after repeated publish errors: %s", last_error)
    summary = {
        "generated": published,
        "duration_s": round(duration, 3),
        "average_rate_per_s": round(published / max(duration, 1e-9), 2),
        "target_events": target_total,
        "stream": settings.stream_key,
    }
    logger.info("generator finished %s", json.dumps(summary, sort_keys=True))
    return published


def main() -> None:
    settings = Settings.from_env()
    stop = threading.Event()

    def handle_signal(signum: int, _frame: object) -> None:
        logger.info("received signal %s, stopping", signum)
        stop.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    run_generator(settings, stop_event=stop)


if __name__ == "__main__":
    main()
