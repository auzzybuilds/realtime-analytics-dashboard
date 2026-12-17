"""Redis Streams consumer that rolls events into per-second buckets."""

from __future__ import annotations

import json
import logging
import signal
import threading
import time
from collections import defaultdict
from typing import Any

from redis import Redis
from redis.exceptions import ResponseError

from app.config import Settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("aggregator")

BATCH_SIZE = 250
BLOCK_MS = 1000


def ensure_group(redis_client: Redis, settings: Settings) -> None:
    """Create the consumer group at the start of the stream if it is missing."""
    try:
        redis_client.xgroup_create(
            settings.stream_key,
            settings.consumer_group,
            id="0",
            mkstream=True,
        )
        logger.info("created consumer group %s", settings.consumer_group)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _decode_fields(raw_fields: dict[Any, Any]) -> dict[str, str]:
    return {
        (key.decode() if isinstance(key, bytes) else str(key)): (
            value.decode() if isinstance(value, bytes) else str(value)
        )
        for key, value in raw_fields.items()
    }


def _empty_bucket() -> dict[str, Any]:
    return {
        "events": 0,
        "errors": 0,
        "pages": {},
        "statuses": {},
        "latencies": [],
    }


def merge_events_into_buckets(
    redis_client: Redis,
    settings: Settings,
    entries: list[tuple[str, dict[str, str]]],
) -> dict[str, int]:
    """Merge parsed events into per-second JSON buckets and update totals.

    Returns counters for the processed batch. This function does not ack the
    stream entries; the caller acks only after the writes succeed.
    """
    if not entries:
        return {"events": 0, "errors": 0}

    per_second: dict[str, dict[str, Any]] = defaultdict(_empty_bucket)
    parsed_events: list[dict[str, Any]] = []
    error_count = 0

    for _entry_id, raw in entries:
        fields = _decode_fields(raw)
        ts_ms = int(float(fields["ts_ms"]))
        ts_seconds = ts_ms // 1000
        status = int(fields["status"])
        latency_ms = float(fields["latency_ms"])
        page = fields["page"]
        is_error = status >= 400
        bucket = per_second[str(ts_seconds)]
        bucket["events"] += 1
        bucket["errors"] += int(is_error)
        bucket["pages"][page] = bucket["pages"].get(page, 0) + 1
        bucket["statuses"][str(status)] = bucket["statuses"].get(str(status), 0) + 1
        bucket["latencies"].append(latency_ms)
        error_count += int(is_error)
        parsed_events.append(
            {
                "event_id": fields.get("event_id", ""),
                "ts_ms": ts_ms,
                "page": page,
                "status": status,
                "latency_ms": latency_ms,
                "country": fields.get("country", ""),
                "device": fields.get("device", ""),
            }
        )

    second_fields = list(per_second.keys())
    existing = redis_client.hmget(settings.seconds_key, second_fields)
    updates: dict[str, str] = {}
    for second, old_raw in zip(second_fields, existing, strict=True):
        new_bucket = per_second[second]
        if old_raw:
            old_bucket = json.loads(old_raw)
            merged = old_bucket
            merged["events"] = int(merged.get("events", 0)) + new_bucket["events"]
            merged["errors"] = int(merged.get("errors", 0)) + new_bucket["errors"]
            for page, count in new_bucket["pages"].items():
                merged.setdefault("pages", {})[page] = (
                    int(merged.get("pages", {}).get(page, 0)) + count
                )
            for status, count in new_bucket["statuses"].items():
                merged.setdefault("statuses", {})[status] = (
                    int(merged.get("statuses", {}).get(status, 0)) + count
                )
            merged.setdefault("latencies", []).extend(new_bucket["latencies"])
            updates[second] = json.dumps(merged, separators=(",", ":"))
        else:
            updates[second] = json.dumps(new_bucket, separators=(",", ":"))

    pipe = redis_client.pipeline(transaction=True)
    pipe.hset(settings.seconds_key, mapping=updates)
    pipe.hincrby(settings.totals_key, "events", len(entries))
    pipe.hincrby(settings.totals_key, "errors", error_count)
    earliest_second = min(second_fields, key=int)
    pipe.hsetnx(settings.totals_key, "started_at", earliest_second)
    pipe.hsetnx(settings.totals_key, "first_event_ts_ms", str(parsed_events[0]["ts_ms"]))
    pipe.expire(settings.seconds_key, settings.metrics_ttl_seconds * 2)
    pipe.expire(settings.totals_key, settings.metrics_ttl_seconds * 2)
    # LPUSH each event in arrival order so the newest event ends up at index 0.
    for event in parsed_events:
        pipe.lpush(settings.recent_key, json.dumps(event, separators=(",", ":")))
    pipe.ltrim(settings.recent_key, 0, settings.recent_events_limit - 1)
    pipe.expire(settings.recent_key, settings.metrics_ttl_seconds * 2)
    pipe.execute()

    return {"events": len(entries), "errors": error_count}


def prune_old_buckets(redis_client: Redis, settings: Settings) -> int:
    """Delete second buckets older than the retention window."""
    cutoff = int(time.time()) - settings.metrics_ttl_seconds
    fields = redis_client.hkeys(settings.seconds_key)
    stale = [field for field in fields if int(field) < cutoff]
    if stale:
        redis_client.hdel(settings.seconds_key, *stale)
    return len(stale)


def process_entries(
    redis_client: Redis,
    settings: Settings,
    entries: list[tuple[str, dict[str, Any]]],
) -> dict[str, int]:
    """Persist a batch and acknowledge the stream entries after success."""
    if not entries:
        return {"events": 0, "errors": 0}
    counts = merge_events_into_buckets(redis_client, settings, entries)
    ids = [entry_id for entry_id, _ in entries]
    redis_client.xack(settings.stream_key, settings.consumer_group, *ids)
    return counts


def read_pending(
    redis_client: Redis,
    settings: Settings,
    count: int = BATCH_SIZE,
) -> list[tuple[str, dict[str, Any]]]:
    """Read messages this consumer delivered but did not yet acknowledge."""
    response = redis_client.xreadgroup(
        settings.consumer_group,
        settings.consumer_name,
        {settings.stream_key: "0"},
        count=count,
    )
    if not response:
        return []
    entries: list[tuple[str, dict[str, Any]]] = []
    for _stream, messages in response:
        entries.extend((entry_id, fields) for entry_id, fields in messages)
    return entries


def read_new(
    redis_client: Redis,
    settings: Settings,
    count: int = BATCH_SIZE,
    block_ms: int = BLOCK_MS,
) -> list[tuple[str, dict[str, Any]]]:
    """Read new messages for the consumer group, blocking briefly if idle."""
    response = redis_client.xreadgroup(
        settings.consumer_group,
        settings.consumer_name,
        {settings.stream_key: ">"},
        count=count,
        block=block_ms,
    )
    if not response:
        return []
    entries: list[tuple[str, dict[str, Any]]] = []
    for _stream, messages in response:
        entries.extend((entry_id, fields) for entry_id, fields in messages)
    return entries


def consume_loop(
    settings: Settings,
    redis_client: Redis | None = None,
    stop_event: threading.Event | None = None,
) -> dict[str, int]:
    """Consume the stream until stopped, returning processed counters."""
    client = redis_client or Redis.from_url(settings.redis_url, decode_responses=True)
    stop = stop_event or threading.Event()
    ensure_group(client, settings)

    totals = {"events": 0, "errors": 0, "batches": 0}
    started = time.monotonic()
    next_log = started + 10.0
    next_prune = started + 30.0
    logger.info(
        "aggregator starting stream=%s group=%s consumer=%s",
        settings.stream_key,
        settings.consumer_group,
        settings.consumer_name,
    )

    # Recover our own unacknowledged messages after a restart.
    while not stop.is_set():
        pending = read_pending(client, settings)
        if not pending:
            break
        counts = process_entries(client, settings, pending)
        totals["events"] += counts["events"]
        totals["errors"] += counts["errors"]
        totals["batches"] += 1
        logger.info("recovered pending batch events=%d", counts["events"])

    while not stop.is_set():
        try:
            entries = read_new(client, settings)
            if entries:
                counts = process_entries(client, settings, entries)
                totals["events"] += counts["events"]
                totals["errors"] += counts["errors"]
                totals["batches"] += 1
        except Exception as exc:
            logger.warning("aggregator loop error, retrying: %s", exc)
            stop.wait(1.0)

        now = time.monotonic()
        if now >= next_log:
            logger.info(
                "progress events=%d errors=%d batches=%d elapsed=%.1fs",
                totals["events"],
                totals["errors"],
                totals["batches"],
                now - started,
            )
            next_log = now + 10.0
        if now >= next_prune:
            try:
                removed = prune_old_buckets(client, settings)
                if removed:
                    logger.info("pruned %d old second buckets", removed)
            except Exception as exc:
                logger.warning("prune failed: %s", exc)
            next_prune = now + 30.0

    logger.info(
        "aggregator stopping total_events=%d total_errors=%d batches=%d",
        totals["events"],
        totals["errors"],
        totals["batches"],
    )
    return totals


def main() -> None:
    settings = Settings.from_env()
    stop = threading.Event()

    def handle_signal(signum: int, _frame: object) -> None:
        logger.info("received signal %s, stopping", signum)
        stop.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    consume_loop(settings, stop_event=stop)


if __name__ == "__main__":
    main()
