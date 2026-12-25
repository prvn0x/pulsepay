"""Delivers webhook events from the outbox, at least once.

Each tenant with due events gets its own lane: an independent task with its own concurrency
limit. A slow endpoint fills its own lane and nothing else. A lane is owned through a session
advisory lock, so replicas share tenants and a dead dispatcher frees its lanes immediately.
"""

import asyncio
import logging
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from typing import Any

import aiohttp
import asyncpg
from prometheus_client import start_http_server
from redis.asyncio import Redis

from pulsepay.core.config import Settings
from pulsepay.core.db import Database
from pulsepay.core.logging import bind
from pulsepay.core.metrics import WEBHOOK_ATTEMPTS, WEBHOOK_LATENCY
from pulsepay.domain.signing import EVENT_ID_HEADER, SIGNATURE_HEADER, sign
from pulsepay.services.webhooks import backoff_s, record_recent, render_body
from pulsepay.workers.runtime import pause, stop_on_signal

logger = logging.getLogger(__name__)

_LANE_LOCK_CLASS = 7_265
_MAX_LANE_PAUSE_S = 2.0
_FLUSH_INTERVAL_S = 0.25

_TENANTS_WITH_WORK = """
SELECT t.id, t.webhook_url, t.webhook_secret FROM tenants t
WHERE EXISTS (SELECT 1 FROM webhook_events e WHERE e.tenant_id = t.id
              AND e.status = 'PENDING' AND e.next_attempt_at <= now())
"""

# `superseded`: a later state of the same payout has already been sent, or at least tried, so
# sending this one now could overwrite it. Only retries and replays can be in that position.
_DUE = """
SELECT e.id, e.payout_id, e.event_type, e.data::text AS data, e.attempts, e.created_at,
       CASE WHEN e.payout_id IS NOT NULL AND (e.attempts > 0 OR e.replays > 0) THEN EXISTS (
           SELECT 1 FROM webhook_events newer
           WHERE newer.payout_id = e.payout_id AND newer.payout_version > e.payout_version
             AND (newer.attempts > 0 OR newer.replays > 0)
       ) ELSE false END AS superseded
FROM webhook_events e
WHERE e.tenant_id = $1 AND e.status = 'PENDING' AND e.next_attempt_at <= now()
  AND e.id <> ALL($3::bigint[])
  AND (e.payout_id IS NULL OR e.payout_id <> ALL($4::bigint[]))
ORDER BY e.next_attempt_at, e.id LIMIT $2
"""

# Matching on `attempts` makes the write a no-op if anyone else recorded this attempt first.
_RECORD = """
UPDATE webhook_events e SET
    status = r.status, attempts = r.attempts, last_status = r.http_status, last_error = r.error,
    last_latency_ms = r.latency_ms, next_attempt_at = now() + r.delay_s * interval '1 second',
    finished_at = CASE WHEN r.status <> 'PENDING' THEN r.at END
FROM unnest($1::bigint[], $2::text[], $3::int[], $4::int[], $5::text[], $6::int[], $7::float8[],
            $8::timestamptz[])
     AS r(id, status, attempts, http_status, error, latency_ms, delay_s, at)
WHERE e.id = r.id AND e.status = 'PENDING' AND e.attempts = r.attempts - 1
"""


@dataclass(slots=True, frozen=True)
class Attempt:
    event: asyncpg.Record
    ok: bool
    http_status: int | None
    error: str | None
    latency_ms: int
    at: datetime


@dataclass(slots=True)
class LaneState:
    limit: int
    failures_in_a_row: int = 0

    @property
    def is_failing(self) -> bool:
        return self.failures_in_a_row >= self.limit


class LaneLocks:
    """Advisory locks held on one dedicated connection. If it dies, so does the ownership."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn
        self._mutex = asyncio.Lock()

    async def acquire(self, tenant_id: int) -> bool:
        return await self._call("SELECT pg_try_advisory_lock($1, $2)", tenant_id)

    async def release(self, tenant_id: int) -> None:
        await self._call("SELECT pg_advisory_unlock($1, $2)", tenant_id)

    async def _call(self, query: str, tenant_id: int) -> bool:
        async with self._mutex:
            try:
                return await self._conn.fetchval(query, _LANE_LOCK_CLASS, tenant_id)
            except TimeoutError:
                # Unknown whether the lock is held. Dropping the connection settles it.
                self._conn.terminate()
                raise

    @property
    def lost(self) -> bool:
        return self._conn.is_closed()


class Dispatcher:
    def __init__(
        self,
        db: Database,
        redis: Redis,
        http: aiohttp.ClientSession,
        locks: LaneLocks,
        settings: Settings,
    ) -> None:
        self._db = db
        self._redis = redis
        self._http = http
        self._locks = locks
        self._settings = settings
        self._lanes: dict[int, asyncio.Task[None]] = {}

    async def run(self, stop: asyncio.Event) -> None:
        try:
            while not stop.is_set():
                if self._locks.lost:
                    raise ConnectionError("lost the connection that owns the delivery lanes")
                try:
                    async with self._db.connection() as conn:
                        tenants = await conn.fetch(_TENANTS_WITH_WORK)
                except Exception:
                    logger.exception("could not look for due webhooks")
                    await pause(stop, 1.0)
                    continue
                for tenant in tenants:
                    if tenant["id"] not in self._lanes:
                        lane = asyncio.create_task(self._run_lane(tenant, stop))
                        self._lanes[tenant["id"]] = lane
                        lane.add_done_callback(partial(self._forget_lane, tenant["id"]))
                await pause(stop, self._settings.webhook_poll_interval_s)
        finally:
            if self._lanes:
                await asyncio.wait(
                    self._lanes.values(), timeout=self._settings.webhook_timeout_s + 2
                )

    def _forget_lane(self, tenant_id: int, _: asyncio.Task[None]) -> None:
        self._lanes.pop(tenant_id, None)

    async def _run_lane(self, tenant: asyncpg.Record, stop: asyncio.Event) -> None:
        tenant_id = tenant["id"]
        with bind(tenant_id=tenant_id):
            try:
                if not await self._locks.acquire(tenant_id):
                    return
                try:
                    await self._drain(tenant, stop)
                finally:
                    await self._locks.release(tenant_id)
            except Exception:
                logger.exception("delivery lane stopped")
                await pause(stop, 1.0)

    async def _drain(self, tenant: asyncpg.Record, stop: asyncio.Event) -> None:
        """Deliver until nothing is due, slowing down while the endpoint keeps failing.

        The lane is topped up while earlier sends are still running, so one slow response
        costs one slot and not the whole lane.
        """
        settings = self._settings
        slots = asyncio.Semaphore(settings.webhook_tenant_concurrency)
        lane = LaneState(limit=settings.webhook_tenant_concurrency)
        running: dict[asyncio.Task[list[Attempt]], list[asyncpg.Record]] = {}
        failed_rounds = 0
        try:
            while not stop.is_set() and not self._locks.lost:
                capacity = settings.webhook_slice_size
                if failed_rounds:  # probe with one small group at a time
                    capacity = 0 if running else settings.webhook_tenant_concurrency
                in_flight = [event for group in running.values() for event in group]
                found = 0
                if capacity > len(in_flight):
                    if not running:
                        lane.failures_in_a_row = 0
                    groups, found = await self._next_groups(
                        tenant["id"], capacity - len(in_flight), in_flight
                    )
                    for group in groups:
                        task = asyncio.create_task(
                            self._send_in_order(tenant, group, slots, lane, stop)
                        )
                        running[task] = group
                if not running:
                    if not found:
                        return
                    continue

                done, _ = await asyncio.wait(running, timeout=_FLUSH_INTERVAL_S)
                attempts = self._collect(done, running)
                await self._record(tenant["id"], attempts, [])
                if any(attempt.ok for attempt in attempts):
                    failed_rounds = 0
                elif attempts:
                    failed_rounds += 1
                    await pause(stop, min(_MAX_LANE_PAUSE_S, 0.25 * 2**failed_rounds))
            if running:
                done, _ = await asyncio.wait(running, timeout=settings.webhook_timeout_s + 1)
                await self._record(tenant["id"], self._collect(done, running), [])
        finally:
            for task in running:
                task.cancel()

    @staticmethod
    def _collect(
        done: set[asyncio.Task[list[Attempt]]],
        running: dict[asyncio.Task[list[Attempt]], list[asyncpg.Record]],
    ) -> list[Attempt]:
        attempts: list[Attempt] = []
        for task in done:
            del running[task]
            attempts += task.result()
        return attempts

    async def _next_groups(
        self, tenant_id: int, limit: int, in_flight: list[asyncpg.Record]
    ) -> tuple[list[list[asyncpg.Record]], int]:
        """Due events grouped by payout, each group in version order, and how many were due."""
        async with self._db.connection() as conn:
            events = await conn.fetch(
                _DUE,
                tenant_id,
                limit,
                [event["id"] for event in in_flight],
                [event["payout_id"] for event in in_flight if event["payout_id"]],
            )
        superseded = [event for event in events if event["superseded"]]
        await self._record(tenant_id, [], superseded)
        groups: dict[Any, list[asyncpg.Record]] = defaultdict(list)
        for event in sorted(events, key=lambda e: e["id"]):
            if not event["superseded"]:
                groups[event["payout_id"] or f"event:{event['id']}"].append(event)
        return list(groups.values()), len(events)

    async def _send_in_order(
        self,
        tenant: asyncpg.Record,
        group: list[asyncpg.Record],
        slots: asyncio.Semaphore,
        lane: LaneState,
        stop: asyncio.Event,
    ) -> list[Attempt]:
        attempts: list[Attempt] = []
        for event in group:
            async with slots:
                # The endpoint has gone bad, or this lane is ending: leave the rest untouched.
                if lane.is_failing or stop.is_set() or self._locks.lost:
                    break
                attempt = await self._send(tenant, event)
                lane.failures_in_a_row = 0 if attempt.ok else lane.failures_in_a_row + 1
            attempts.append(attempt)
        return attempts

    async def _send(self, tenant: asyncpg.Record, event: asyncpg.Record) -> Attempt:
        body = render_body(
            event["id"], event["event_type"], event["created_at"].isoformat(), event["data"]
        )
        headers = {
            "Content-Type": "application/json",
            EVENT_ID_HEADER: f"evt_{event['id']}",
            SIGNATURE_HEADER: sign(tenant["webhook_secret"], body),
        }
        status: int | None = None
        error: str | None = None
        started = time.perf_counter()
        try:
            async with self._http.post(
                tenant["webhook_url"], data=body, headers=headers, allow_redirects=False
            ) as response:
                status = response.status
                snippet = await response.content.read(300)
                if not 200 <= status < 300:
                    error = f"HTTP {status}: {snippet.decode('utf-8', 'replace')}"
                    error = error.replace("\x00", "")
        except TimeoutError:
            error = f"no response within {self._settings.webhook_timeout_s:g}s"
        except (aiohttp.ClientError, OSError) as exc:
            error = f"{type(exc).__name__}: {exc}"[:300]
        elapsed = time.perf_counter() - started
        WEBHOOK_LATENCY.observe(elapsed)
        return Attempt(
            event, error is None, status, error, round(elapsed * 1000), datetime.now(UTC)
        )

    async def _record(
        self, tenant_id: int, attempts: list[Attempt], superseded: list[asyncpg.Record]
    ) -> None:
        settings = self._settings
        rows: list[tuple[Any, ...]] = []
        for attempt in attempts:
            number = attempt.event["attempts"] + 1
            delay = 0.0
            if attempt.ok:
                outcome = "DELIVERED"
            elif number >= settings.webhook_max_attempts:
                outcome = "DEAD"
            else:
                outcome = "PENDING"
                delay = backoff_s(
                    number, settings.webhook_backoff_base_s, settings.webhook_backoff_max_s
                )
            WEBHOOK_ATTEMPTS.labels("retry" if outcome == "PENDING" else outcome.lower()).inc()
            rows.append(
                (
                    attempt.event["id"],
                    outcome,
                    number,
                    attempt.http_status,
                    attempt.error,
                    attempt.latency_ms,
                    delay,
                    attempt.at,
                )
            )
        for event in superseded:
            WEBHOOK_ATTEMPTS.labels("superseded").inc()
            rows.append(
                (
                    event["id"],
                    "SUPERSEDED",
                    event["attempts"] + 1,
                    None,
                    "a newer state of this payout was already sent",
                    None,
                    0.0,
                    datetime.now(UTC),
                )
            )
        if not rows:
            return

        async def write(conn: Any) -> None:
            await conn.execute(_RECORD, *(list(column) for column in zip(*rows, strict=True)))

        # If this fails the events stay PENDING and are sent again: at least once, never lost.
        await self._db.transact(write)
        if attempts:
            await record_recent(
                self._redis,
                tenant_id,
                [
                    {
                        "event_id": a.event["id"],
                        "type": a.event["event_type"],
                        "ok": a.ok,
                        "status": a.http_status,
                        "latency_ms": a.latency_ms,
                        "attempt": a.event["attempts"] + 1,
                        "at": a.at,
                    }
                    for a in attempts
                ],
            )


async def main(settings: Settings) -> None:
    start_http_server(settings.metrics_port)
    stop = stop_on_signal()
    # The pool plus the lock connection together stay within the dispatcher's budget.
    db = await Database.connect(
        settings.database_url,
        size=settings.dispatcher_pool_size - 1,
        app_name="pulsepay-dispatcher",
        acquire_timeout_s=settings.pool_acquire_timeout_s,
    )
    lock_conn = await asyncpg.connect(
        settings.database_url,
        command_timeout=10,
        server_settings={"application_name": "pulsepay-dispatcher-locks"},
    )
    redis = Redis.from_url(settings.redis_url, socket_timeout=2, socket_connect_timeout=2)
    # limit=0: each lane has its own cap, and a shared one would let a slow tenant use it up.
    connector = aiohttp.TCPConnector(limit=0)
    timeout = aiohttp.ClientTimeout(total=settings.webhook_timeout_s)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as http:
        logger.info("webhook dispatcher started")
        try:
            await Dispatcher(db, redis, http, LaneLocks(lock_conn), settings).run(stop)
        finally:
            await lock_conn.close()
            await db.close()
            await redis.aclose()
            logger.info("webhook dispatcher stopped")
