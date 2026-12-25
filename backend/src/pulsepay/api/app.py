from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from pulsepay.api import routes_money, routes_payouts, routes_simulations, routes_webhooks
from pulsepay.api.context import AppContext, Context
from pulsepay.api.errors import install_error_handlers
from pulsepay.api.middleware import RequestTelemetry
from pulsepay.core.cache import SingleFlightCache
from pulsepay.core.config import Settings
from pulsepay.core.db import Database
from pulsepay.services.mock_receiver import MockReceiver


def _base_app(settings: Settings, *, title: str, pool_size: int, app_name: str) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        settings.upload_dir.mkdir(parents=True, exist_ok=True)
        db = await Database.connect(
            settings.database_url,
            size=pool_size,
            app_name=app_name,
            acquire_timeout_s=settings.pool_acquire_timeout_s,
        )
        redis = Redis.from_url(settings.redis_url, socket_timeout=2, socket_connect_timeout=2)
        app.state.context = AppContext(
            settings=settings,
            db=db,
            redis=redis,
            cache=SingleFlightCache(
                redis, fresh_s=settings.analytics_fresh_s, stale_s=settings.analytics_stale_s
            ),
            receiver=MockReceiver(db, redis),
        )
        try:
            yield
        finally:
            await redis.aclose()
            await db.close()

    app = FastAPI(title=title, version="1.0.0", lifespan=lifespan)
    app.add_middleware(RequestTelemetry)
    install_error_handlers(app)

    @app.get("/healthz", tags=["operations"])
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", tags=["operations"])
    async def readyz(ctx: Context) -> dict[str, str]:
        """Ready means PostgreSQL answers. Redis is optional by design, so it is not checked."""
        async with ctx.db.connection() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ready"}

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def create_api(settings: Settings) -> FastAPI:
    app = _base_app(
        settings, title="PulsePay API", pool_size=settings.api_pool_size, app_name="pulsepay-api"
    )
    app.include_router(routes_money.router)
    app.include_router(routes_payouts.router)
    app.include_router(routes_webhooks.router)
    app.include_router(routes_webhooks.receiver_router)
    if settings.enable_simulations:
        app.include_router(routes_simulations.router)
    return app


def create_receiver(settings: Settings) -> FastAPI:
    """The mock receiver alone, so webhook traffic does not eat into the API's CPU."""
    app = _base_app(
        settings, title="PulsePay mock receiver", pool_size=1, app_name="pulsepay-receiver"
    )
    app.include_router(routes_webhooks.receiver_router)
    return app
