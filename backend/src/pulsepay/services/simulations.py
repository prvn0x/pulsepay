"""The dashboard's stress buttons.

They run on the server because browsers open only about six connections per host, which
would quietly turn "50 concurrent transfers" into six.
"""

import asyncio
import time
import uuid
from collections import Counter
from typing import Any

from pulsepay.core.cache import SingleFlightCache
from pulsepay.core.db import Database
from pulsepay.services import accounts, webhooks
from pulsepay.services.mock_receiver import MockReceiver, Mode
from pulsepay.services.payouts import load_analytics
from pulsepay.services.transfers import create_transfer


async def opposing_transfers(
    db: Database, account_a: int, account_b: int, amount_cents: int, count: int
) -> dict[str, Any]:
    async def snapshot() -> dict[str, Any]:
        async with db.connection() as conn:
            pair = [await accounts.get_account(conn, a) for a in (account_a, account_b)]
            return {
                "accounts": {str(a["id"]): a["balance_cents"] for a in pair},
                "system": await accounts.system_balance(conn),
            }

    before = await snapshot()
    run = uuid.uuid4().hex
    started = time.perf_counter()
    responses = await asyncio.gather(
        *(
            create_transfer(
                db,
                key=f"sim-{run}-{n}",
                from_account_id=account_a if n % 2 == 0 else account_b,
                to_account_id=account_b if n % 2 == 0 else account_a,
                amount_cents=amount_cents,
            )
            for n in range(count)
        )
    )
    elapsed = time.perf_counter() - started
    return {
        "requests": count,
        "duration_ms": round(elapsed * 1000),
        "responses": dict(Counter(str(r.status) for r in responses)),
        "before": before,
        "after": await snapshot(),
    }


async def analytics_storm(
    db: Database, cache: SingleFlightCache, tenant_id: int, count: int
) -> dict[str, Any]:
    async def load() -> dict[str, Any]:
        async with db.connection() as conn:
            return await load_analytics(conn, tenant_id)

    async def refresh() -> int:
        started = time.perf_counter()
        await cache.get(f"analytics:{tenant_id}", load)
        return round((time.perf_counter() - started) * 1000)

    loads_before = cache.loads
    latencies = await asyncio.gather(*(refresh() for _ in range(count)))
    return {
        "requests": count,
        "database_loads": cache.loads - loads_before,
        "latency_p50_ms": webhooks.percentile(list(latencies), 0.5),
        "latency_p95_ms": webhooks.percentile(list(latencies), 0.95),
    }


async def webhook_burst(
    db: Database, receiver: MockReceiver, slow_tenant: int, healthy_tenant: int, count: int
) -> dict[str, Any]:
    await receiver.set_mode(slow_tenant, Mode.DELAY)
    await receiver.set_mode(healthy_tenant, Mode.OK)
    async with db.connection() as conn:
        burst_id = await webhooks.create_burst(conn, [slow_tenant, healthy_tenant], count)
    return {"burst_id": str(burst_id), "slow_tenant": slow_tenant, "healthy_tenant": healthy_tenant}
