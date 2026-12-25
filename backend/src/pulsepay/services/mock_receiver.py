"""Built-in webhook endpoint that can be told to misbehave.

It also does what a real receiver should: check the signature, and ignore an event whose
version is not newer than what it already has for that payout.
"""

import asyncio
import time
from enum import StrEnum
from typing import Any

import orjson
from redis.asyncio import Redis

from pulsepay.core.db import Database
from pulsepay.core.errors import AppError, NotFound
from pulsepay.domain import signing

DELAY_S = 10
_MODE_CACHE_S = 0.25
_STATE_TTL_S = 900

# KEYS: stats hash, payout state. ARGV: version, status, ttl.
_APPLY = """
redis.call('HINCRBY', KEYS[1], 'received', 1)
local current = redis.call('HGET', KEYS[2], 'version')
if current and tonumber(current) >= tonumber(ARGV[1]) then
    redis.call('HINCRBY', KEYS[1], 'ignored_not_newer', 1)
    return 0
end
redis.call('HSET', KEYS[2], 'version', ARGV[1], 'status', ARGV[2])
redis.call('EXPIRE', KEYS[2], ARGV[3])
return 1
"""


class Mode(StrEnum):
    OK = "200"
    ERROR = "500"
    DELAY = "delay"


class MockReceiver:
    def __init__(self, db: Database, redis: Redis) -> None:
        self._db = db
        self._redis = redis
        self._modes: dict[int, tuple[float, Mode]] = {}
        self._secrets: dict[int, str] = {}

    async def get_mode(self, tenant_id: int) -> Mode:
        cached = self._modes.get(tenant_id)
        if cached and time.monotonic() - cached[0] < _MODE_CACHE_S:
            return cached[1]
        raw: Any = await self._redis.get(f"mock:mode:{tenant_id}")
        mode = Mode(raw.decode()) if raw else Mode.OK
        self._modes[tenant_id] = (time.monotonic(), mode)
        return mode

    async def set_mode(self, tenant_id: int, mode: Mode) -> None:
        await self._secret(tenant_id)
        await self._redis.set(f"mock:mode:{tenant_id}", mode.value)
        self._modes.pop(tenant_id, None)

    async def stats(self, tenant_id: int) -> dict[str, Any]:
        await self._secret(tenant_id)
        raw: Any = await self._redis.hgetall(f"mock:stats:{tenant_id}")
        counters = {key.decode(): int(value) for key, value in raw.items()}
        return {
            "mode": await self.get_mode(tenant_id),
            "received": counters.get("received", 0),
            "ignored_not_newer": counters.get("ignored_not_newer", 0),
            "bad_signature": counters.get("bad_signature", 0),
        }

    async def payout_state(self, tenant_id: int, payout_id: int) -> dict[str, Any]:
        raw: Any = await self._redis.hgetall(f"mock:payout:{tenant_id}:{payout_id}")
        if not raw:
            raise NotFound("Receiver has no recent state for this payout")
        return {"version": int(raw[b"version"]), "status": raw[b"status"].decode()}

    async def receive(self, tenant_id: int, body: bytes, signature: str) -> dict[str, Any]:
        secret = await self._secret(tenant_id)
        mode = await self.get_mode(tenant_id)
        if mode is Mode.DELAY:
            await asyncio.sleep(DELAY_S)
        elif mode is Mode.ERROR:
            raise AppError("Simulated failure", code="SIMULATED_FAILURE", status=500)

        stats_key = f"mock:stats:{tenant_id}"
        if not signing.verify(secret, body, signature):
            await self._redis.hincrby(stats_key, "bad_signature", 1)
            raise AppError("Signature is missing or wrong", code="BAD_SIGNATURE", status=401)
        try:
            data = orjson.loads(body)["data"]
            payout_id = data.get("payout_id")
            version, status = data.get("version"), data.get("status")
        except (orjson.JSONDecodeError, KeyError, TypeError, AttributeError):
            raise AppError("Body is not a PulsePay event", code="BAD_EVENT") from None
        if payout_id is None:
            await self._redis.hincrby(stats_key, "received", 1)
            return {"received": True, "applied": True}
        applied = await self._redis.eval(
            _APPLY,
            2,
            stats_key,
            f"mock:payout:{tenant_id}:{payout_id}",
            version,
            status,
            _STATE_TTL_S,
        )
        return {"received": True, "applied": bool(applied)}

    async def _secret(self, tenant_id: int) -> str:
        if tenant_id not in self._secrets:
            async with self._db.connection() as conn:
                secret = await conn.fetchval(
                    "SELECT webhook_secret FROM tenants WHERE id = $1", tenant_id
                )
            if secret is None:
                raise NotFound(f"Tenant {tenant_id} does not exist", code="TENANT_NOT_FOUND")
            self._secrets[tenant_id] = secret
        return self._secrets[tenant_id]
