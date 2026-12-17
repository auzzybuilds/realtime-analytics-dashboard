from __future__ import annotations

import json
import time

from app.aggregator import (
    ensure_group,
    process_entries,
    prune_old_buckets,
    read_new,
    read_pending,
)
from app.metrics import get_metrics


def add_event(redis_client, settings, *, page: str, status: int, ts_ms: int, latency: float, event_id: str) -> str:
    return redis_client.xadd(
        settings.stream_key,
        {
            "event_id": event_id,
            "ts_ms": str(ts_ms),
            "page": page,
            "status": str(status),
            "latency_ms": str(latency),
            "country": "US",
            "device": "desktop",
        },
    )


def test_consumer_rolls_up_buckets_totals_and_recent_feed(redis_client, settings) -> None:
    ensure_group(redis_client, settings)
    second_ms = (int(time.time()) // 1) * 1000
    add_event(redis_client, settings, page="/", status=200, ts_ms=second_ms, latency=100.0, event_id="e1")
    add_event(redis_client, settings, page="/pricing", status=500, ts_ms=second_ms + 10, latency=500.0, event_id="e2")
    add_event(redis_client, settings, page="/", status=200, ts_ms=second_ms + 20, latency=300.0, event_id="e3")

    entries = read_new(redis_client, settings, block_ms=50)
    assert len(entries) == 3
    counts = process_entries(redis_client, settings, entries)
    assert counts == {"events": 3, "errors": 1}

    totals = redis_client.hgetall(settings.totals_key)
    assert int(totals["events"]) == 3
    assert int(totals["errors"]) == 1
    assert redis_client.xpending(settings.stream_key, settings.consumer_group)["pending"] == 0

    recent = [json.loads(item) for item in redis_client.lrange(settings.recent_key, 0, -1)]
    assert [item["event_id"] for item in recent] == ["e3", "e2", "e1"]

    second_key = str(second_ms // 1000)
    bucket = json.loads(redis_client.hget(settings.seconds_key, second_key))
    assert bucket["events"] == 3
    assert bucket["errors"] == 1
    assert bucket["pages"] == {"/": 2, "/pricing": 1}


def test_metrics_snapshot_computes_rates_pages_and_p95(redis_client, settings) -> None:
    ensure_group(redis_client, settings)
    now_ms = int(time.time()) * 1000
    add_event(redis_client, settings, page="/", status=200, ts_ms=now_ms - 2000, latency=100.0, event_id="a")
    add_event(redis_client, settings, page="/pricing", status=500, ts_ms=now_ms - 1000, latency=500.0, event_id="b")
    add_event(redis_client, settings, page="/", status=200, ts_ms=now_ms, latency=300.0, event_id="c")
    process_entries(redis_client, settings, read_new(redis_client, settings, block_ms=50))

    snapshot = get_metrics(redis_client, settings, window_seconds=60)
    assert snapshot["window_seconds"] == 60
    assert len(snapshot["series"]) == 60
    assert snapshot["window_events"] == 3
    assert snapshot["window_errors"] == 1
    assert snapshot["error_rate"] == round(1 / 3, 4)
    assert snapshot["total_events"] == 3
    assert snapshot["latency_p95_ms"] == 500.0
    assert snapshot["latency_avg_ms"] == 300.0
    assert snapshot["top_pages"][0] == {"page": "/", "events": 2, "share": round(2 / 3, 4)}
    assert snapshot["status_counts"] == {"200": 2, "500": 1}
    assert snapshot["current_events_per_second"] > 0
    assert snapshot["recent_events"][0]["event_id"] == "c"


def test_metrics_empty_store_returns_zeroes(redis_client, settings) -> None:
    snapshot = get_metrics(redis_client, settings, window_seconds=30)
    assert snapshot["window_events"] == 0
    assert snapshot["total_events"] == 0
    assert snapshot["error_rate"] == 0.0
    assert snapshot["top_pages"] == []
    assert snapshot["recent_events"] == []
    assert len(snapshot["series"]) == 30


def test_duplicate_second_batches_merge(redis_client, settings) -> None:
    ensure_group(redis_client, settings)
    now_ms = int(time.time()) * 1000
    add_event(redis_client, settings, page="/", status=200, ts_ms=now_ms, latency=100.0, event_id="a")
    process_entries(redis_client, settings, read_new(redis_client, settings, block_ms=50))
    add_event(redis_client, settings, page="/", status=200, ts_ms=now_ms + 5, latency=120.0, event_id="b")
    process_entries(redis_client, settings, read_new(redis_client, settings, block_ms=50))

    totals = redis_client.hgetall(settings.totals_key)
    assert int(totals["events"]) == 2
    bucket = json.loads(redis_client.hget(settings.seconds_key, str(now_ms // 1000)))
    assert bucket["events"] == 2
    assert len(bucket["latencies"]) == 2


def test_unacknowledged_messages_can_be_recovered(redis_client, settings) -> None:
    ensure_group(redis_client, settings)
    now_ms = int(time.time()) * 1000
    add_event(redis_client, settings, page="/docs", status=200, ts_ms=now_ms, latency=90.0, event_id="p1")
    add_event(redis_client, settings, page="/docs", status=200, ts_ms=now_ms, latency=95.0, event_id="p2")

    first_read = read_new(redis_client, settings, block_ms=50)
    assert len(first_read) == 2
    assert redis_client.xpending(settings.stream_key, settings.consumer_group)["pending"] == 2

    pending = read_pending(redis_client, settings)
    assert len(pending) == 2
    counts = process_entries(redis_client, settings, pending)
    assert counts["events"] == 2
    assert redis_client.xpending(settings.stream_key, settings.consumer_group)["pending"] == 0


def test_old_buckets_are_pruned(redis_client, settings) -> None:
    now = int(time.time())
    redis_client.hset(
        settings.seconds_key,
        mapping={
            str(now - settings.metrics_ttl_seconds - 5): json.dumps({"events": 1}),
            str(now): json.dumps({"events": 2}),
        },
    )
    removed = prune_old_buckets(redis_client, settings)
    assert removed == 1
    assert redis_client.hexists(settings.seconds_key, str(now)) == 1
