"""FastAPI application: JSON metrics endpoint plus the static dashboard."""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import AsyncIterator

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from redis import Redis
from redis.exceptions import RedisError

from app.config import Settings
from app.metrics import get_metrics

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"


def create_app(
    settings: Settings | None = None,
    redis_url: str | None = None,
) -> FastAPI:
    app_settings = settings or Settings.from_env()
    if redis_url is not None:
        app_settings = replace(app_settings, redis_url=redis_url)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.redis = Redis.from_url(app_settings.redis_url, decode_responses=True)
        try:
            app.state.redis.ping()
        except RedisError:
            # The API should still boot so /api/health can report the outage.
            pass
        yield
        app.state.redis.close()

    app = FastAPI(
        title="Live Web Analytics API",
        description="Read model for a Redis Streams clickstream aggregator.",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.settings = app_settings

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    @app.get("/", include_in_schema=False)
    def dashboard() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/api/health")
    def health() -> JSONResponse:
        try:
            app.state.redis.ping()
        except RedisError as exc:
            return JSONResponse(
                status_code=503,
                content={"status": "degraded", "redis": "unreachable", "detail": str(exc)},
            )
        return JSONResponse(
            {"status": "ok", "redis": "ok", "stream": app_settings.stream_key}
        )

    @app.get("/api/metrics")
    def metrics(
        window: int = Query(
            default=app_settings.window_default,
            ge=5,
            le=app_settings.window_max,
            description="Trailing window size in seconds.",
        ),
    ) -> dict[str, object]:
        try:
            return get_metrics(app.state.redis, app_settings, window_seconds=window)
        except RedisError as exc:
            raise HTTPException(status_code=503, detail=f"metrics store unavailable: {exc}") from exc

    return app


app = create_app()
