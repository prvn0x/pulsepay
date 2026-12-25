import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from pulsepay import migrate
from pulsepay.api.app import create_api
from pulsepay.api.context import AppContext
from pulsepay.core.config import Settings
from pulsepay.workers.batch_worker import BatchWorker

HEADER = "external_ref,recipient_account_id,amount_cents,updated_at"


def pytest_collection_modifyitems(items):
    for item in items:
        if "integration" in str(item.path):
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session")
def settings(tmp_path_factory) -> Settings:
    return Settings(
        upload_dir=tmp_path_factory.mktemp("uploads"),
        ingest_chunk_rows=50,
        settle_chunk_rows=20,
        analytics_fresh_s=0.5,
        webhook_backoff_base_s=0.01,
        webhook_timeout_s=0.5,
        webhook_max_attempts=3,
    )


@pytest.fixture(autouse=True)
async def clean_state(settings: Settings) -> None:
    """Every test starts from a freshly migrated and seeded database."""
    conn = await asyncpg.connect(settings.database_url)
    await conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await migrate.migrate(conn)
    await migrate.seed(conn, "http://receiver.invalid")
    await conn.close()
    redis = Redis.from_url(settings.redis_url)
    await redis.flushdb()
    await redis.aclose()


@pytest.fixture
async def app(clean_state, settings: Settings) -> AsyncIterator[FastAPI]:
    app = create_api(settings)
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
def ctx(app: FastAPI) -> AppContext:
    return app.state.context


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
def worker(ctx: AppContext) -> BatchWorker:
    return BatchWorker(ctx.db, ctx.settings)


@pytest.fixture
def upload(client: httpx.AsyncClient):
    async def _upload(*rows: str, tenant: int = 1, **headers: str) -> httpx.Response:
        body = "\n".join((HEADER, *rows)) + "\n"
        return await client.post(
            f"/tenants/{tenant}/payout-batches",
            files={"file": ("payouts.csv", body.encode(), "text/csv")},
            headers=headers,
        )

    return _upload


@pytest.fixture
def process(client: httpx.AsyncClient, upload, worker: BatchWorker):
    """Upload rows, run the worker until idle and return the finished batch."""

    async def _process(*rows: str, tenant: int = 1) -> dict:
        response = await upload(*rows, tenant=tenant)
        assert response.status_code == 202, response.text
        while await worker.run_once():
            pass
        batch_id = response.json()["id"]
        return (await client.get(f"/tenants/{tenant}/payout-batches/{batch_id}")).json()

    return _process


@pytest.fixture
def assert_books_balance(ctx: AppContext):
    async def _check() -> None:
        async with ctx.db.connection() as conn:
            assert await conn.fetchval("SELECT min(balance_cents) FROM accounts") >= 0
            wrong = await conn.fetch(
                """SELECT a.id FROM accounts a
                   LEFT JOIN ledger_entries l ON l.account_id = a.id
                   GROUP BY a.id HAVING a.balance_cents <> COALESCE(sum(l.amount_cents), 0)"""
            )
            assert wrong == []
            unbalanced = await conn.fetch(
                """SELECT journal_id FROM ledger_entries WHERE kind <> 'FUNDING'
                   GROUP BY journal_id HAVING sum(amount_cents) <> 0"""
            )
            assert unbalanced == []
            fees = await conn.fetchval(
                "SELECT COALESCE(sum(fee_cents), 0)::bigint FROM payouts WHERE status = 'SETTLED'"
            )
            assert fees == await conn.fetchval("SELECT balance_cents FROM accounts WHERE id = 1")

    return _check


def new_key() -> dict[str, str]:
    return {"Idempotency-Key": uuid.uuid4().hex}


def upload_files(settings: Settings) -> list[Path]:
    return list(settings.upload_dir.iterdir())
