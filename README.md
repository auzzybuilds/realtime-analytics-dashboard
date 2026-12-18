# Real-Time Analytics Dashboard

[![CI](https://github.com/auzzybuilds/realtime-analytics-dashboard/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/auzzybuilds/realtime-analytics-dashboard/actions/workflows/ci.yml)

A live web analytics dashboard fed by a simulated clickstream: a generator publishes page-view events to a Redis Stream, a consumer group rolls them into per-second aggregates, and FastAPI serves a dashboard that refreshes every second.

![Dashboard showing live events per second, top pages, error rate and a live event feed](docs/dashboard.webp)

## Measured 5-minute run

Continuous run on 2026-12-17: `RUN_SECONDS=300`, target 25 events/s, Redis 7.2.7 and Python 3.12. The screenshot above is a full-page capture taken during that run.

| Measurement | Result |
| --- | --- |
| Events published | 7,500 |
| Generator duration / average rate | 300.0 s / 25.00 events/s |
| Events consumed and acknowledged | 7,500 |
| Consumer batches | 3,000 |
| Pending stream entries after run | 0 |
| Overall error rate | 4.19% (314 errors) |
| 5-minute throughput: average / peak | 24.82 / 25 events/s |
| 5-minute latency: p95 / average | 436.4 ms / 217.4 ms |
| 60-second snapshot at 11:05:06 UTC | 1,500 events, 25.0 events/s, 3.47% error rate |

**Top pages over the 5-minute window:** `/` 1,457 (19.6%), `/docs` 1,235 (16.6%), `/features` 1,079 (14.5%), `/pricing` 865 (11.6%), `/blog` 833 (11.2%), `/login` 585 (7.9%), `/signup` 489 (6.6%), `/checkout` 468 (6.3%).

**HTTP status mix:** 200: 6,742 · 201: 165 · 204: 96 · 304: 129 · 404: 105 · 429: 75 · 500: 133.

The generator injects an 8-second failure burst every 60 seconds, which causes the repeating spikes in the error-rate chart.

## Architecture

```mermaid
flowchart LR
    G["Generator<br/>25 events/s + error bursts"] -->|"XADD events:web"| S[("Redis Stream<br/>events:web")]
    S -->|"XREADGROUP + XACK"| A["Aggregator<br/>Python consumer"]
    A -->|"HSET per-second buckets<br/>HINCRBY totals<br/>LPUSH recent feed"| R[("Redis read model")]
    R -->|"HMGET + compute"| API["FastAPI<br/>/api/metrics"]
    API -->|"JSON every 1 s"| UI["Dashboard<br/>HTML + Canvas"]
```

- `app/generator.py` publishes weighted pages, statuses, latency, country and device at a fixed average rate.
- `app/aggregator.py` groups a batch by event second, merges per-second JSON buckets, updates totals and recent events, and acknowledges stream entries with `XACK` only after the writes succeed. On restart it recovers its own pending entries first.
- `app/metrics.py` reads the requested window in one `HMGET` and computes throughput, error rate, top pages, status mix, p95 latency and recent events.
- `static/` is a plain HTML/CSS/JS dashboard with canvas charts that polls `/api/metrics?window=60` every second.

## Run it

### Docker Compose

```bash
docker compose up --build
```

Open <http://localhost:8000>; API docs are at <http://localhost:8000/docs>. Stop with `Ctrl+C`, or `docker compose down`. Docker was not available in the build environment, so this Compose stack was not run locally; CI validates the Compose file.

### Without Docker

You need Python 3.12 and a running Redis server on port 6379.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt

# Terminal 1
.venv/bin/python -m app.aggregator

# Terminal 2
.venv/bin/uvicorn app.api:app --host 0.0.0.0 --port 8000

# Terminal 3: bounded demo run
RUN_SECONDS=300 EVENTS_PER_SECOND=25 .venv/bin/python -m app.generator
```

Check the API:

```bash
curl http://localhost:8000/api/health
curl "http://localhost:8000/api/metrics?window=60"
```

## Tests

```bash
# Redis must be reachable; tests use database 15 and flush it.
TEST_REDIS_URL=redis://localhost:6379/15 .venv/bin/pytest
```

Result from this build: **14 passed in 0.94 s** (one Starlette deprecation warning). Tests cover event schema and incident timing, exact target publishing to a real Redis Stream, consumer-group rollups and totals, bucket merging, pending-message recovery and `XACK`, bucket pruning, metrics calculations, API validation and static assets. CI runs the same tests with a Redis service and validates the Compose file.

## Known limits

- The generator is simulated traffic, not a web SDK or production ingest path.
- Duplicate delivery after a crash between the aggregate write and `XACK` can double-count; counters are not idempotent yet.
- The read path rescans the window on every request, and one Redis instance has no replication here.
- Next steps: idempotent writes keyed by stream message ID, a latency histogram, multiple consumers, and server-sent events or WebSockets instead of polling.

## Notes

- Configuration is read from environment variables: `REDIS_URL`, `EVENTS_PER_SECOND`, `RUN_SECONDS`, `STREAM_KEY`, `CONSUMER_GROUP`, `CONSUMER_NAME`, `METRICS_TTL_SECONDS`, `METRICS_PREFIX`, `RECENT_KEY`.
- Metrics in this README come from the run logs and `/api/metrics` responses captured during the 5-minute run.

## Project structure

```text
realtime-analytics-dashboard/
├── app/
│   ├── aggregator.py    # Redis Streams consumer and per-second rollups
│   ├── api.py           # FastAPI app, health and metrics endpoints
│   ├── config.py        # Environment settings
│   ├── generator.py     # Simulated clickstream producer
│   └── metrics.py       # Read-model computation for the API
├── static/              # Dashboard HTML, CSS, JS
├── tests/               # pytest suite against real Redis
├── docs/dashboard.webp  # Screenshot from the 5-minute run
├── Dockerfile
├── docker-compose.yml
└── .github/workflows/ci.yml
```

## License

MIT © 2026 Auzzy. See [LICENSE](LICENSE).
