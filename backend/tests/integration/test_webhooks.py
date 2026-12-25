import asyncio
import time
from collections import defaultdict

import aiohttp
import asyncpg
import orjson
import pytest
from aiohttp import web

from pulsepay.domain import signing
from pulsepay.services import webhooks
from pulsepay.workers.dispatcher import Dispatcher, LaneLocks

T1 = "2026-12-01T10:00:00Z"


class Endpoint:
    """A real HTTP endpoint whose answers the test controls, per tenant path."""

    def __init__(self) -> None:
        self.received: dict[int, list[dict]] = defaultdict(list)
        self.status: dict[int, int] = defaultdict(lambda: 200)
        self.delay: dict[int, float] = defaultdict(float)
        self.fail_types: set[str] = set()
        self.slow_sequences: set[int] = set()
        self.signatures: list[tuple[bytes, str]] = []
        self.concurrent = self.peak = 0
        self.busy = asyncio.Event()  # set by the first request

    async def handle(self, request: web.Request) -> web.Response:
        tenant = int(request.match_info["tenant"])
        body = await request.read()
        event = orjson.loads(body)
        self.concurrent += 1
        self.busy.set()
        self.peak = max(self.peak, self.concurrent)
        try:
            slow = event["data"].get("sequence") in self.slow_sequences
            await asyncio.sleep(0.4 if slow else self.delay[tenant])
        finally:
            self.concurrent -= 1
        self.received[tenant].append(event)
        self.signatures.append((body, request.headers[signing.SIGNATURE_HEADER]))
        status = 503 if event["type"] in self.fail_types else self.status[tenant]
        return web.Response(status=status, text="answer")


@pytest.fixture
async def endpoint(ctx):
    endpoint = Endpoint()
    app = web.Application()
    app.router.add_post("/{tenant}", endpoint.handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    async with ctx.db.connection() as conn:
        await conn.execute("UPDATE tenants SET webhook_url = $1 || id", f"http://127.0.0.1:{port}/")
    yield endpoint
    await runner.cleanup()


@pytest.fixture
async def dispatcher(ctx, endpoint):
    """A running dispatcher. Yields a helper that waits until no event is pending."""
    stop = asyncio.Event()
    lock_conn = await asyncpg.connect(ctx.settings.database_url)
    timeout = aiohttp.ClientTimeout(total=ctx.settings.webhook_timeout_s)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        instance = Dispatcher(ctx.db, ctx.redis, http, LaneLocks(lock_conn), ctx.settings)
        task = asyncio.create_task(instance.run(stop))

        async def settled(tenant: int, timeout_s: float = 20) -> list[asyncpg.Record]:
            deadline = time.monotonic() + timeout_s
            while time.monotonic() < deadline:
                async with ctx.db.connection() as conn:
                    rows = await conn.fetch(
                        "SELECT * FROM webhook_events WHERE tenant_id = $1 ORDER BY id", tenant
                    )
                if rows and all(row["status"] != "PENDING" for row in rows):
                    return rows
                await asyncio.sleep(0.05)
            raise AssertionError("events still pending")

        yield settled
        stop.set()
        await task
    await lock_conn.close()


async def test_every_state_change_is_delivered_signed_and_in_order(
    ctx, process, endpoint, dispatcher
):
    await process(*(f"r{n},1001,100,{T1}" for n in range(30)))
    rows = await dispatcher(1)
    assert {row["status"] for row in rows} == {"DELIVERED"}
    versions = defaultdict(list)
    for event in endpoint.received[1]:
        versions[event["data"]["external_ref"]].append(event["data"]["version"])
    assert len(versions) == 30
    assert all(seen == [1, 2] for seen in versions.values())
    async with ctx.db.connection() as conn:
        secret = await conn.fetchval("SELECT webhook_secret FROM tenants WHERE id = 1")
    assert all(signing.verify(secret, body, header) for body, header in endpoint.signatures)


async def test_failures_are_retried_then_kept_then_replayed(client, process, endpoint, dispatcher):
    endpoint.fail_types = {"payout.settled"}
    await process(f"a,1001,100,{T1}")
    created, settled = await dispatcher(1)
    assert created["status"] == "DELIVERED"
    assert (settled["status"], settled["attempts"], settled["last_status"]) == ("DEAD", 3, 503)

    dead = (await client.get("/tenants/1/webhooks/events")).json()["items"]
    assert [e["id"] for e in dead] == [settled["id"]]
    replay_url = f"/tenants/1/webhooks/events/{settled['id']}/replay"
    assert (await client.post(replay_url.replace("/1/", "/2/", 1))).status_code == 404

    endpoint.fail_types = set()
    assert (await client.post(replay_url)).status_code == 202
    _, settled = await dispatcher(1)
    assert (settled["status"], settled["replays"]) == ("DELIVERED", 1)
    assert (await client.post(replay_url)).status_code == 409


async def test_a_late_retry_never_overwrites_a_newer_state(process, endpoint, dispatcher):
    endpoint.fail_types = {"payout.created"}
    await process(f"a,1001,100,{T1}")
    created, settled = await dispatcher(1)
    assert (created["status"], settled["status"]) == ("SUPERSEDED", "DELIVERED")
    assert endpoint.received[1][-1]["type"] == "payout.settled"


async def test_slow_tenant_does_not_delay_a_healthy_one(ctx, client, endpoint, dispatcher):
    endpoint.delay[1] = 5
    burst = await client.post(
        "/simulations/webhook-burst",
        json={"slow_tenant_id": 1, "healthy_tenant_id": 2, "events_per_tenant": 100},
    )
    started = time.monotonic()
    await dispatcher(2, timeout_s=5)
    assert time.monotonic() - started < 2
    progress = (await client.get(f"/simulations/webhook-burst/{burst.json()['burst_id']}")).json()
    assert progress[1]["delivered"] == 100
    assert progress[0]["delivered"] == 0
    assert endpoint.peak <= 2 * ctx.settings.webhook_tenant_concurrency


async def test_lane_has_one_owner_and_is_freed_when_its_connection_dies(ctx):
    first, second = [await asyncpg.connect(ctx.settings.database_url) for _ in range(2)]
    assert await LaneLocks(first).acquire(1)
    assert not await LaneLocks(second).acquire(1)
    first.terminate()
    for _ in range(50):
        if await LaneLocks(second).acquire(1):
            break
        await asyncio.sleep(0.05)
    else:
        raise AssertionError("lane was not released")
    await second.close()


async def test_mock_receiver_checks_signature_and_ignores_older_versions(ctx, client):
    async with ctx.db.connection() as conn:
        secret = await conn.fetchval("SELECT webhook_secret FROM tenants WHERE id = 1")

    async def deliver(version: int, status: str) -> dict:
        body = orjson.dumps({"data": {"payout_id": 5, "version": version, "status": status}})
        headers = {signing.SIGNATURE_HEADER: signing.sign(secret, body)}
        response = await client.post("/mock-webhook/1", content=body, headers=headers)
        assert response.status_code == 200
        return response.json()

    assert (await deliver(2, "SETTLED"))["applied"]
    assert not (await deliver(1, "CREATED"))["applied"]
    assert (await client.get("/mock-webhook/1/payouts/5")).json()["status"] == "SETTLED"
    assert (await client.post("/mock-webhook/1", content=b"{}")).status_code == 401
    await client.put("/mock-webhook/1/mode", json={"mode": "500"})
    assert (await client.post("/mock-webhook/1", content=b"{}")).status_code == 500
    stats = (await client.get("/mock-webhook/1")).json()
    assert (stats["ignored_not_newer"], stats["bad_signature"]) == (1, 1)


async def test_one_slow_response_does_not_hold_up_its_lane(ctx, endpoint, dispatcher):
    endpoint.slow_sequences = set(range(1, 2_000, 100))
    async with ctx.db.connection() as conn:
        await webhooks.create_burst(conn, [1], 2_000)
    started = time.monotonic()
    rows = await dispatcher(1)
    # Waiting for the slowest event of each slice of 200 would take at least 4 s.
    assert time.monotonic() - started < 3.5
    assert {row["status"] for row in rows} == {"DELIVERED"}
    assert len(endpoint.received[1]) == 2_000


async def test_stopping_finishes_open_requests_and_starts_no_more(ctx, endpoint):
    endpoint.delay[1] = 0.3
    async with ctx.db.connection() as conn:
        await webhooks.create_burst(conn, [1], 100)
    stop = asyncio.Event()
    lock_conn = await asyncpg.connect(ctx.settings.database_url)
    async with aiohttp.ClientSession() as http:
        dispatcher = Dispatcher(ctx.db, ctx.redis, http, LaneLocks(lock_conn), ctx.settings)
        task = asyncio.create_task(dispatcher.run(stop))
        await endpoint.busy.wait()
        await asyncio.sleep(0.05)
        stop.set()
        await task
    await lock_conn.close()
    async with ctx.db.connection() as conn:
        delivered = await conn.fetchval(
            "SELECT count(*) FROM webhook_events WHERE status = 'DELIVERED'"
        )
    assert delivered == len(endpoint.received[1]) == ctx.settings.webhook_tenant_concurrency
