from __future__ import annotations

import random
from dataclasses import replace

from app.generator import (
    PAGES,
    generate_event,
    in_incident,
    publish_events,
    run_generator,
)

PAGE_NAMES = {name for name, _ in PAGES}
NORMAL_STATUSES = {200, 201, 204, 304, 404, 429, 500}


def test_generate_event_has_expected_shape() -> None:
    rng = random.Random(42)
    event = generate_event(rng, ts_ms=1_700_000_000_000, incident=False)
    assert set(event) == {"event_id", "ts_ms", "page", "status", "latency_ms", "country", "device"}
    assert event["ts_ms"] == 1_700_000_000_000
    assert event["page"] in PAGE_NAMES
    assert event["status"] in NORMAL_STATUSES
    assert 5.0 <= event["latency_ms"] <= 5000.0
    assert len(str(event["event_id"])) == 32


def test_incident_window_cycles_every_sixty_seconds() -> None:
    assert in_incident(0.0) is False
    assert in_incident(21.9) is False
    assert in_incident(22.0) is True
    assert in_incident(29.9) is True
    assert in_incident(30.0) is False
    assert in_incident(82.0) is True


def test_publish_events_without_events_is_noop(redis_client, settings) -> None:
    assert publish_events(redis_client, settings, []) == 0
    assert redis_client.xlen(settings.stream_key) == 0


def test_generator_publishes_target_count_to_stream(redis_client, settings) -> None:
    limited = replace(
        settings,
        events_per_second=20.0,
        run_seconds=0.6,
        stream_key="test:stream:rate",
    )
    published = run_generator(
        limited,
        redis_client=redis_client,
        rng=random.Random(7),
    )
    assert published == 12
    assert redis_client.xlen(limited.stream_key) == 12
    entries = redis_client.xrange(limited.stream_key)
    fields = entries[0][1]
    assert fields["page"] in PAGE_NAMES
    assert int(fields["status"]) in NORMAL_STATUSES
