"""Webhook outbox queries shared by the API and the dispatcher."""

import random
import uuid
from typing import Any

import orjson
from redis.asyncio import Redis
from redis.exceptions import RedisError

from pulsepay.core.db import Connection
from pulsepay.core.errors import AppError, NotFound

_RECENT_LIMIT = 200
_COUNT_CAP = 10_000


def render_body(event_id: int, event_type: str, created_at: str, data: str) -> bytes:
    """`data` is already JSON. Every attempt sends byte-identical content."""
    return (
        f'{{"id":"evt_{event_id}","type":"{event_type}","created_at":"{created_at}","data":{data}}}'
    ).encode()


def backoff_s(attempts: int, base_s: float, max_s: float) -> float:
    """Exponential backoff with jitter, so a recovering endpoint is not hit all at once."""
    ceiling = min(max_s, base_s * 2 ** (attempts - 1))
    return ceiling * random.uniform(0.5, 1.0)


def recent_key(tenant_id: int) -> str:
    return f"webhooks:recent:{tenant_id}"


async def record_recent(redis: Redis, tenant_id: int, deliveries: list[dict[str, Any]]) -> None:
    """Keep the last deliveries for the dashboard. Telemetry only: losing it is harmless."""
    key = recent_key(tenant_id)
    try:
        async with redis.pipeline(transaction=False) as pipe:
            pipe.lpush(key, *(orjson.dumps(d) for d in deliveries))
            pipe.ltrim(key, 0, _RECENT_LIMIT - 1)
            pipe.expire(key, 86_400)
            await pipe.execute()
    except (RedisError, OSError):
        pass


def percentile(values: list[int], fraction: float) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))]


async def delivery_stats(conn: Connection, redis: Redis, tenant_id: int) -> dict[str, Any]:
    # Counts are capped: nobody needs an exact number for a million-event backlog.
    counts = {
        status: await conn.fetchval(
            f"""SELECT count(*) FROM (SELECT 1 FROM webhook_events
                WHERE tenant_id = $1 AND status = '{status}' LIMIT {_COUNT_CAP}) capped""",
            tenant_id,
        )
        for status in ("PENDING", "DEAD")
    }
    try:
        recent = [orjson.loads(r) for r in await redis.lrange(recent_key(tenant_id), 0, -1)]
    except (RedisError, OSError):
        recent = []
    latencies = [d["latency_ms"] for d in recent]
    return {
        "pending": counts["PENDING"],
        "dead": counts["DEAD"],
        "count_cap": _COUNT_CAP,
        "latency_p50_ms": percentile(latencies, 0.5),
        "latency_p95_ms": percentile(latencies, 0.95),
        "recent": recent[:20],
    }


async def list_events(
    conn: Connection, tenant_id: int, *, status: str, before: int | None, limit: int
) -> dict[str, Any]:
    rows = await conn.fetch(
        f"""SELECT id, event_type, payout_id, payout_version, status, attempts, replays,
                   last_status, last_error, last_latency_ms, created_at, next_attempt_at,
                   finished_at, data::text AS data
            FROM webhook_events
            WHERE tenant_id = $1 AND status = '{status}' AND id < $2 ORDER BY id DESC LIMIT $3""",
        tenant_id,
        before or 2**63 - 1,
        limit + 1,
    )
    items = [{**dict(row), "data": orjson.loads(row["data"])} for row in rows[:limit]]
    return {"items": items, "next_before": items[-1]["id"] if len(rows) > limit else None}


async def replay(conn: Connection, tenant_id: int, event_id: int) -> dict[str, Any]:
    row = await conn.fetchrow(
        """UPDATE webhook_events SET status = 'PENDING', attempts = 0, replays = replays + 1,
                  next_attempt_at = now(), finished_at = NULL
           WHERE id = $1 AND tenant_id = $2 AND status = 'DEAD' RETURNING id, status, replays""",
        event_id,
        tenant_id,
    )
    if row is not None:
        return dict(row)
    status = await conn.fetchval(
        "SELECT status FROM webhook_events WHERE id = $1 AND tenant_id = $2", event_id, tenant_id
    )
    if status is None:
        raise NotFound(f"Webhook event {event_id} does not exist", code="EVENT_NOT_FOUND")
    raise AppError(
        f"Only DEAD events can be replayed; this one is {status}", code="NOT_REPLAYABLE", status=409
    )


async def replay_all(conn: Connection, tenant_id: int, limit: int = 1_000) -> int:
    rows = await conn.fetch(
        """UPDATE webhook_events SET status = 'PENDING', attempts = 0, replays = replays + 1,
                  next_attempt_at = now(), finished_at = NULL
           WHERE id IN (SELECT id FROM webhook_events WHERE tenant_id = $1 AND status = 'DEAD'
                        ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED)
           RETURNING id""",
        tenant_id,
        limit,
    )
    return len(rows)


async def create_burst(conn: Connection, tenant_ids: list[int], count: int) -> uuid.UUID:
    """Queue test events. They go ahead of a tenant's own backlog, which would otherwise be
    what the burst measures."""
    burst_id = uuid.uuid4()
    await conn.execute(
        """INSERT INTO webhook_events (tenant_id, burst_id, event_type, data, next_attempt_at)
           SELECT t.id, $1, 'webhook.test', jsonb_build_object('burst_id', $1::uuid, 'sequence', n),
                  now() - interval '1 day'
           FROM unnest($2::bigint[]) AS t(id), generate_series(1, $3::int) AS n""",
        burst_id,
        tenant_ids,
        count,
    )
    return burst_id


async def burst_progress(conn: Connection, burst_id: uuid.UUID) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        """SELECT tenant_id, count(*) AS total,
                  count(*) FILTER (WHERE status = 'DELIVERED') AS delivered,
                  count(*) FILTER (WHERE status = 'PENDING') AS pending,
                  count(*) FILTER (WHERE status = 'DEAD') AS dead,
                  round(1000 * extract(epoch FROM percentile_cont(0.95) WITHIN GROUP (
                      ORDER BY finished_at - created_at) FILTER (WHERE status = 'DELIVERED')))::int
                    AS delivered_p95_ms
           FROM webhook_events WHERE burst_id = $1 GROUP BY tenant_id ORDER BY tenant_id""",
        burst_id,
    )
    if not rows:
        raise NotFound(f"Burst {burst_id} does not exist", code="BURST_NOT_FOUND")
    return [dict(row) for row in rows]
