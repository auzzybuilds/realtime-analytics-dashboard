from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from app.aggregator import ensure_group, process_entries, read_new
from app.api import create_app


@pytest.fixture
def client(redis_client, settings):
    application = create_app(settings=settings, redis_url=settings.redis_url)
    with TestClient(application) as test_client:
        yield test_client


def seed_events(redis_client, settings) -> None:
    ensure_group(redis_client, settings)
    now_ms = int(time.time()) * 1000
    for index, (page, status, latency) in enumerate(
        [("/", 200, 110.0), ("/pricing", 500, 700.0), ("/docs", 200, 150.0)]
    ):
        redis_client.xadd(
            settings.stream_key,
            {
                "event_id": f"api-{index}",
                "ts_ms": str(now_ms + index),
                "page": page,
                "status": str(status),
                "latency_ms": str(latency),
                "country": "US",
                "device": "desktop",
            },
        )
    process_entries(redis_client, settings, read_new(redis_client, settings, block_ms=50))


def test_dashboard_and_static_assets_are_served(client) -> None:
    index = client.get("/")
    assert index.status_code == 200
    assert "Signal" in index.text
    assert "Events per second" in index.text

    script = client.get("/static/app.js")
    assert script.status_code == 200
    assert "fetch(" in script.text

    styles = client.get("/static/style.css")
    assert styles.status_code == 200
    assert "#f26a2e" in styles.text


def test_health_reports_redis_ok(client) -> None:
    response = client.get("/api/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert response.json()["redis"] == "ok"


def test_metrics_endpoint_returns_computed_snapshot(client, redis_client, settings) -> None:
    seed_events(redis_client, settings)
    response = client.get("/api/metrics?window=30")
    assert response.status_code == 200
    data = response.json()
    assert data["window_seconds"] == 30
    assert data["window_events"] == 3
    assert data["window_errors"] == 1
    assert data["error_rate"] == round(1 / 3, 4)
    assert data["top_pages"][0]["page"] == "/"
    assert len(data["series"]) == 30
    assert len(data["recent_events"]) == 3


def test_metrics_endpoint_validates_window(client) -> None:
    assert client.get("/api/metrics?window=2").status_code == 422
    assert client.get("/api/metrics?window=901").status_code == 422
