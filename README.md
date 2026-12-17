# Real-Time Analytics Dashboard

A live web analytics dashboard fed by a simulated clickstream. A generator publishes page-view events to a Redis Stream, a consumer group rolls them into per-second aggregates, and a FastAPI service serves a dashboard that refreshes every second.

![Dashboard showing live events per second, top pages, error rate and a live event feed](docs/dashboard.webp)

## Results from the real run

These numbers come from a continuous 5-minute run (`RUN_SECONDS=300`, target `25` events per second) on 2026-12-17. The dashboard above is a full-page screenshot taken during that run.

| Measurement | Result |
| --- | --- |
| Generator target | 25 events/s for 300 s |
| Events published | 7,500 |
| Generator duration | 300.0 s (25.00 events/s actual average) |
| Events consumed and acknowledged | 7,500 |
| Consumer batches | 3,000 |
| Pending stream entries after run | 0 |
| Overall error rate | 4.19% (314 errors) |
| 5-minute window: average / peak throughput | 24.82 / 25 events/s |
| 5-minute window: latency p95 / average | 436.4 ms / 217.4 ms |
| 60-second snapshot at 11:05:06 UTC | 1,500 events, 25.0 events/s, 3.47% error rate |

### Top pages over the full 5-minute window

| Rank | Page | Events | Share |
| ---: | --- | ---: | ---: |
| 1 | `/` | 1,457 | 19.6% |
| 2 | `/docs` | 1,235 | 16.6% |
| 3 | `/features` | 1,079 | 14.5% |
| 4 | `/pricing` | 865 | 11.6% |
| 5 | `/blog` | 833 | 11.2% |
| 6 | `/login` | 585 | 7.9% |
| 7 | `/signup` | 489 | 6.6% |
| 8 | `/checkout` | 468 | 6.3% |

### HTTP status breakdown over the full 5-minute window

| Status | Events | Share |
| ---: | ---: | ---: |
| 200 | 6,742 | 90.6% |
| 201 | 165 | 2.2% |
| 204 | 96 | 1.3% |
| 304 | 129 | 1.7% |
| 404 | 105 | 1.4% |
| 429 | 75 | 1.0% |
| 500 | 133 | 1.8% |

### What the screenshot shows

- **Live events / sec:** the 5-second rolling arrival rate, with the 60-second peak and average.
- **Error rate:** errors divided by requests in the trailing 60 seconds. The spikes are expected: the generator injects an 8-second failure burst every 60 seconds.
- **Events per second and error rate:** canvas line charts over the trailing 60 seconds.
- **Top pages:** ranked bars for the most requested paths in the window.
- **Live feed:** the latest 8 events from the Redis list written by the consumer.

## Architecture

```mermaid
flowchart LR
    G["Generator<br/>25 events/s + error bursts"] -->|"XADD events:web"| S[("Redis Stream<br/>events:web")]
    S -->|"XREADGROUP + XACK"| A["Aggregator<br/>Python consumer"]
    A -->|"HSET per-second buckets<br/>HINCRBY totals<br/>LPUSH recent feed"| R[("Redis read model")]
    R -->|"HMGET + compute"| API["FastAPI<br/>/api/metrics"]
    API -->|"JSON every 1 s"| UI["Dashboard<br/>HTML + Canvas"]
```

| Service | Role | Port |
| --- | --- | --- |
| `redis` | Stream log plus aggregate read model | 6379 (internal) |
| `generator` | Simulates website traffic and appends events | none |
| `aggregator` | Consumer-group reader that builds the read model | none |
| `api` | Serves `/api/metrics`, `/api/health` and the dashboard | 8000 |

## How it works

This section explains each moving part and the trade-offs behind it.

### 1. Event generation

`app/generator.py` produces events at a controlled average rate. It does not sleep once per event. It wakes every 200 ms, adds `events_per_second * 0.2` to a fractional carry, and publishes the whole-number part. That keeps the long-run rate accurate without timer drift.

Each event has this schema:

| Field | Example | Notes |
| --- | --- | --- |
| `event_id` | 32-character hex string | Generated per event |
| `ts_ms` | `1765959614000` | Event time in Unix milliseconds |
| `page` | `/pricing` | One of 9 weighted paths |
| `status` | `200` | Weighted HTTP status |
| `latency_ms` | `214.7` | Log-normal around a status-dependent mean |
| `country` | `US` | Weighted country code |
| `device` | `desktop` | desktop / mobile / tablet |

An error is any event with `status >= 400`. Baseline traffic has about 3% errors. Every 60 seconds the generator simulates an incident for 8 seconds (phase 22 s to 30 s), with more `429` and `500` responses. That is why the error-rate chart has repeating spikes.

The simulator publishes with `XADD ... MAXLEN ~ 50000`, which caps stream memory without exact trimming on every write.

### 2. Redis Streams as the transport

A Redis Stream is an append-only log with consumer groups. The aggregator uses `XGROUP CREATE events:web aggregators 0 MKSTREAM` so a fresh deployment starts from the first available event. It reads with `XREADGROUP ... STREAMS events:web >`, which gives each message to one consumer in the group.

The aggregator acknowledges a batch with `XACK` only after the aggregate writes succeed. This gives at-least-once processing. If the process dies after reading but before acknowledging, the message stays pending. On restart, the consumer first reads its own pending entries with `XREADGROUP ... STREAMS events:web 0` and processes them before reading new messages.

Why Redis Streams here instead of Kafka? The workload is small, the project needs one local service, and Redis also stores the read model. Kafka would add brokers and a separate store. The same consumer-group pattern (append log, offsets/pending, multiple consumers) still applies.

### 3. Aggregation into per-second buckets

`app/aggregator.py` does not store every raw event in Redis after processing. It groups a batch by the event's second (`ts_ms // 1000`) and merges counts into a JSON bucket in the hash `metrics:web:seconds`:

```json
{
  "events": 25,
  "errors": 1,
  "pages": {"/": 6, "/docs": 4, "/pricing": 3},
  "statuses": {"200": 23, "404": 1, "429": 1},
  "latencies": [102.4, 214.7, "..."]
}
```

Each batch does one `HMGET` for the touched seconds, merges in Python, and writes back with `HSET` in a transaction. The same transaction increments `metrics:web:totals` (`events`, `errors`) and pushes events onto the `events:web:recent` list with `LPUSH` + `LTRIM 0 49`. Pushing in arrival order leaves the newest event at index 0. The buckets keep raw latencies so the API can compute an exact p95 inside the window; a production system at much higher rate would use a histogram instead.

Buckets older than `METRICS_TTL_SECONDS` (900 s by default) are deleted every 30 seconds, and the keys have a TTL, so idle data does not stay forever.

### 4. Read model and API

The dashboard calls `GET /api/metrics?window=60`. `app/metrics.py` reads the requested second buckets with one `HMGET`, then computes:

- `series`: one point per second with `events`, `errors`, and `error_rate`
- `current_events_per_second`: average over the last 5 seconds (smoother than one partial second)
- `peak_events_per_second` and `events_per_second_avg` over the whole window
- `error_rate = window_errors / window_events`
- `top_pages` sorted by event count, with share of window events
- `latency_p95_ms` using the nearest-rank method and `latency_avg_ms`
- `recent_events` from the capped Redis list

`window` is validated between 5 and 900 seconds. The API bootstraps even if Redis is down so `GET /api/health` can return HTTP 503 with a clear status instead of failing at startup. `/api/metrics` also returns 503 on a Redis error.

### 5. Dashboard

The dashboard is plain HTML, CSS and JavaScript served by FastAPI from `static/`. There is no frontend build step. JavaScript polls `/api/metrics?window=60` every second with a 4-second abort timeout. If a request fails, the pill changes from **Live** to **Reconnecting** and polling continues. Charts are drawn on `<canvas>` with the device pixel ratio applied; top pages and the feed are regular DOM elements. The design uses ember `#F26A2E`, bone `#F4F1EC`, and ink `#0A0A0A` with Instrument Serif and IBM Plex Sans.

### 6. Failure behavior and limits

| Situation | Behavior |
| --- | --- |
| Generator loses Redis briefly | Logs a warning, keeps pacing, continues on the next tick |
| Consumer crashes before `XACK` | Messages remain pending and are recovered by the same consumer name on restart |
| Consumer crashes after aggregate write, before `XACK` | The message can be processed twice; counters are not idempotent yet |
| Redis is down | API health and metrics return 503; dashboard shows Reconnecting |
| Consumer is slower than producer | `MAXLEN ~ 50000` bounds the stream; once full, old entries are trimmed |

Known limits: a single Redis instance has no replication here, the read path rescans the whole window on each request, and `HINCRBY` counters assume no duplicate delivery. For higher volume or stricter correctness, the next steps would be idempotent writes keyed by stream message ID, a histogram for latency, multiple consumers for parallel processing, and server-sent events or WebSockets instead of polling.

## Run it

### With Docker Compose

```bash
docker compose up --build
```

Open <http://localhost:8000>. The API docs are at <http://localhost:8000/docs>. Stop with `Ctrl+C`; add `-v` if you also want to remove volumes.

Useful commands:

```bash
docker compose logs -f generator aggregator
docker compose down
```

Configuration is read from environment variables (set in `docker-compose.yml`):

| Variable | Default | Purpose |
| --- | --- | --- |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection |
| `EVENTS_PER_SECOND` | `25` | Generator rate |
| `RUN_SECONDS` | `0` | `0` runs until stopped; a positive number stops after that many seconds |
| `STREAM_KEY` | `events:web` | Stream name |
| `CONSUMER_GROUP` | `aggregators` | Consumer group |
| `CONSUMER_NAME` | `aggregator-1` | Consumer name (also used for pending recovery) |
| `METRICS_TTL_SECONDS` | `900` | Bucket retention |
| `METRICS_PREFIX` | `metrics:web` | Read-model key prefix |
| `RECENT_KEY` | `events:web:recent` | Recent-event list key |

### Without Docker

You need Python 3.12 and a running Redis server on port 6379.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt

# Terminal 1
.venv/bin/python -m app.aggregator

# Terminal 2
.venv/bin/uvicorn app.api:app --host 0.0.0.0 --port 8000

# Terminal 3: a bounded demo run
RUN_SECONDS=300 EVENTS_PER_SECOND=25 .venv/bin/python -m app.generator
```

### API examples

```bash
curl http://localhost:8000/api/health
curl "http://localhost:8000/api/metrics?window=60"
```

`/api/metrics` returns keys such as `window_events`, `current_events_per_second`, `error_rate`, `top_pages`, `status_counts`, `latency_p95_ms`, `series`, and `recent_events`. The full schema is visible in Swagger at `/docs`.

## Tests

```bash
# Redis must be reachable; tests use database 15 and flush it.
TEST_REDIS_URL=redis://localhost:6379/15 .venv/bin/pytest
```

Result from this build: **14 passed** (`pytest`, 1.09 s).

The 14 tests cover:

- event schema, allowed pages/statuses, and latency bounds
- incident window timing
- exact target count published to a real Redis Stream
- consumer-group rollup of pages, statuses, totals, buckets, and recent-feed order
- window metrics: error rate, p95 latency, average latency, top pages, empty store
- merging multiple batches in the same second
- pending-message recovery and `XACK`
- pruning expired buckets
- API health, metrics output, window validation, and static asset serving

## Project structure

```text
realtime-analytics-dashboard/
├── app/
│   ├── aggregator.py    # Redis Streams consumer and per-second rollups
│   ├── api.py           # FastAPI app, health and metrics endpoints
│   ├── config.py        # Environment settings
│   ├── generator.py     # Simulated clickstream producer
│   └── metrics.py       # Read-model computation for the API
├── static/
│   ├── app.js           # Polling dashboard and canvas charts
│   ├── index.html       # Dashboard markup
│   └── style.css        # Dashboard styling
├── tests/               # pytest suite against real Redis
├── docs/dashboard.webp  # Screenshot from the 5-minute run
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── requirements-dev.txt
```

## Verification notes

- The live run used Redis 7.2.7 and Python 3.12 with the modules in `app/`, the same commands defined in `docker-compose.yml`.
- The included Docker image and Compose stack were **not built or run** here because Docker is not available in this environment. The tests and the screenshot above came from running the services natively.
- Metrics in this README are taken directly from the run logs and `/api/metrics` responses captured during that run.
