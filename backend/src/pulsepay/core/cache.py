"""Read-through cache that lets one caller at a time recompute a value.

Three layers keep a refresh stampede away from PostgreSQL:
  1. callers in this process share one in-flight lookup per key;
  2. a short Redis lock elects one process to recompute an expired value;
  3. everyone else gets the slightly stale value meanwhile.

Redis is an optimisation only. If it is down, layer 1 and a small in-process
copy still protect the database.
"""

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import orjson
from redis.asyncio import Redis
from redis.exceptions import RedisError

from pulsepay.core.metrics import CACHE_LOOKUPS

logger = logging.getLogger(__name__)

type Loader = Callable[[], Awaitable[dict[str, Any]]]
type Entry = dict[str, Any]

_LOCK_TTL_MS = 5_000
_FOLLOWER_WAIT_S = 2.0
_RELEASE_LOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""


class _RedisDown(Exception):
    pass


async def _guard(call: Awaitable[Any]) -> Any:
    """Tell Redis failures apart from the loader's own, which must reach the caller."""
    try:
        return await call
    except (RedisError, OSError) as exc:
        raise _RedisDown(str(exc)) from exc


class SingleFlightCache:
    def __init__(self, redis: Redis, *, fresh_s: float, stale_s: float) -> None:
        self._redis = redis
        self._fresh_s = fresh_s
        self._stale_s = stale_s
        self._inflight: dict[str, asyncio.Task[Entry]] = {}
        self._local: dict[str, Entry] = {}
        self.loads = 0

    async def get(self, key: str, loader: Loader) -> Entry:
        """Return `{"at": epoch_seconds, "data": ...}`."""
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(self._lookup(key, loader))
            self._inflight[key] = task
            task.add_done_callback(lambda _: self._inflight.pop(key, None))
        else:
            CACHE_LOOKUPS.labels("coalesced").inc()
        # Shielded: one disconnecting client must not cancel the others' lookup.
        return await asyncio.shield(task)

    def _is_fresh(self, entry: Entry | None) -> bool:
        return entry is not None and time.time() - entry["at"] < self._fresh_s

    async def _lookup(self, key: str, loader: Loader) -> Entry:
        try:
            return await self._lookup_shared(key, loader)
        except _RedisDown as exc:
            logger.warning("cache degraded to in-process", extra={"reason": str(exc)})
            local = self._local.get(key)
            if local is not None and self._is_fresh(local):
                return local
            return await self._load(key, loader)

    async def _lookup_shared(self, key: str, loader: Loader) -> Entry:
        cached = await self._read(key)
        if cached is not None and self._is_fresh(cached):
            CACHE_LOOKUPS.labels("hit").inc()
            return cached

        lock_key, token = f"{key}:lock", uuid.uuid4().hex
        if await _guard(self._redis.set(lock_key, token, nx=True, px=_LOCK_TTL_MS)):
            try:
                entry = await self._load(key, loader)
                # The answer is already in hand; failing to share it is not a failure.
                with contextlib.suppress(_RedisDown):
                    ttl_ms = int(self._stale_s * 1000)
                    await _guard(self._redis.set(key, orjson.dumps(entry), px=ttl_ms))
                return entry
            finally:
                with contextlib.suppress(_RedisDown):
                    await _guard(self._redis.eval(_RELEASE_LOCK, 1, lock_key, token))

        if cached is not None:
            CACHE_LOOKUPS.labels("stale").inc()
            return cached
        deadline = time.monotonic() + _FOLLOWER_WAIT_S
        while time.monotonic() < deadline:
            await asyncio.sleep(0.05)
            if (shared := await self._read(key)) is not None:
                CACHE_LOOKUPS.labels("follower").inc()
                return shared
        return await self._load(key, loader)

    async def _read(self, key: str) -> Entry | None:
        raw = await _guard(self._redis.get(key))
        return orjson.loads(raw) if raw else None

    async def _load(self, key: str, loader: Loader) -> Entry:
        CACHE_LOOKUPS.labels("load").inc()
        self.loads += 1
        # Stamped before the query so an entry is never treated as newer than its data.
        started = time.time()
        entry: Entry = {"at": started, "data": await loader()}
        self._local[key] = entry
        return entry
