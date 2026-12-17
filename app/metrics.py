"""Read-side aggregation for the dashboard API.

The consumer writes compact per-second JSON buckets. The API reads the buckets
inside the requested window and computes the charts and summary cards on each
request. This keeps the stream consumer simple and makes the read model easy
to rebuild from the retained buckets.
"""

from __future__ import annotations

import json
import math
import time
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from redis import Redis

from app.config import Settings

DEFAULT_ERROR_STATUSES = ("404", "429", "500")


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return round(ordered[min(index, len(ordered) - 1)], 1)


def _as_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def get_metrics(
    redis_client: Redis,
    settings: Settings,
    window_seconds: int | None = None,
) -> dict[str, Any]:
    """Build a complete dashboard snapshot for the trailing window."""
    window = window_seconds or settings.window_default
    window = max(1, min(int(window), settings.window_max))
    now = int(time.time())
    start = now - window + 1

    fields = [str(second) for second in range(start, now + 1)]
    raw_buckets = redis_client.hmget(settings.seconds_key, fields)
    totals_raw = redis_client.hgetall(settings.totals_key) or {}
    recent_raw = redis_client.lrange(settings.recent_key, 0, 11) or []

    series: list[dict[str, Any]] = []
    page_counts: Counter[str] = Counter()
    status_counts: Counter[str] = Counter()
    latencies: list[float] = []
    window_events = 0
    window_errors = 0

    for offset, raw in enumerate(raw_buckets):
        second = start + offset
        bucket: dict[str, Any] = {}
        if raw:
            try:
                bucket = json.loads(raw)
            except (TypeError, ValueError):
                bucket = {}
        events = int(bucket.get("events", 0))
        errors = int(bucket.get("errors", 0))
        window_events += events
        window_errors += errors
        page_counts.update({str(k): int(v) for k, v in bucket.get("pages", {}).items()})
        status_counts.update(
            {str(k): int(v) for k, v in bucket.get("statuses", {}).items()}
        )
        latencies.extend(_as_float(value) for value in bucket.get("latencies", []))
        series.append(
            {
                "t": second,
                "label": datetime.fromtimestamp(second, tz=timezone.utc).strftime("%H:%M:%S"),
                "events": events,
                "errors": errors,
                "error_rate": round(errors / events, 4) if events else 0.0,
            }
        )

    recent_events: list[dict[str, Any]] = []
    for raw in recent_raw:
        try:
            recent_events.append(json.loads(raw))
        except (TypeError, ValueError):
            continue

    recent_seconds = min(5, window)
    recent_slice = series[-recent_seconds:]
    current_eps = (
        sum(point["events"] for point in recent_slice) / recent_seconds
        if recent_slice
        else 0.0
    )
    peak_eps = max((point["events"] for point in series), default=0)
    top_pages = [
        {
            "page": page,
            "events": count,
            "share": round(count / window_events, 4) if window_events else 0.0,
        }
        for page, count in page_counts.most_common(8)
    ]
    status_breakdown = [
        {
            "status": status,
            "events": count,
            "share": round(count / window_events, 4) if window_events else 0.0,
        }
        for status, count in sorted(status_counts.items(), key=lambda item: int(item[0]))
    ]
    total_events = int(totals_raw.get("events", 0) or 0)
    total_errors = int(totals_raw.get("errors", 0) or 0)
    started_at_value = totals_raw.get("started_at")
    try:
        started_at = (
            datetime.fromtimestamp(int(started_at_value), tz=timezone.utc).isoformat()
            if started_at_value
            else None
        )
    except (TypeError, ValueError):
        started_at = None

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "window_seconds": window,
        "window_start": start,
        "window_end": now,
        "current_events_per_second": round(current_eps, 2),
        "peak_events_per_second": peak_eps,
        "events_per_second_avg": round(window_events / window, 2),
        "window_events": window_events,
        "window_errors": window_errors,
        "error_rate": round(window_errors / window_events, 4) if window_events else 0.0,
        "total_events": total_events,
        "total_errors": total_errors,
        "total_error_rate": round(total_errors / total_events, 4) if total_events else 0.0,
        "started_at": started_at,
        "latency_p95_ms": _p95(latencies),
        "latency_avg_ms": round(sum(latencies) / len(latencies), 1) if latencies else 0.0,
        "top_pages": top_pages,
        "status_counts": dict(sorted(status_counts.items())),
        "status_breakdown": status_breakdown,
        "series": series,
        "recent_events": recent_events,
    }
