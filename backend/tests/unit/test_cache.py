import asyncio

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from pulsepay.core.cache import SingleFlightCache


class BrokenRedis:
    async def get(self, *_):
        raise RedisConnectionError("down")


async def test_concurrent_callers_share_one_load_even_without_redis():
    cache = SingleFlightCache(BrokenRedis(), fresh_s=5, stale_s=60)
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.02)
        return {"n": calls}

    results = await asyncio.gather(*(cache.get("k", load) for _ in range(100)))
    assert calls == 1
    assert all(r["data"] == {"n": 1} for r in results)
    await cache.get("k", load)
    assert calls == 1


async def test_failed_load_is_not_remembered():
    cache = SingleFlightCache(BrokenRedis(), fresh_s=5, stale_s=60)

    async def fail():
        raise ValueError("boom")

    async def succeed():
        return {"ok": True}

    with pytest.raises(ValueError, match="boom"):
        await cache.get("k", fail)
    assert (await cache.get("k", succeed))["data"] == {"ok": True}


async def test_loader_timeout_is_not_mistaken_for_a_redis_failure():
    class EmptyRedis:
        async def get(self, *_):
            return None

        async def set(self, *_, **__):
            return True

        async def eval(self, *_):
            return 1

    cache = SingleFlightCache(EmptyRedis(), fresh_s=5, stale_s=60)
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        raise TimeoutError

    with pytest.raises(TimeoutError):
        await cache.get("k", load)
    assert calls == 1
