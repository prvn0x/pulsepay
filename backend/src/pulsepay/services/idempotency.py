"""Idempotency keys that commit or roll back together with the work they protect.

Two concurrent requests with one key are serialised by the primary key: the second
INSERT waits for the first transaction, then reads its stored response.
"""

import hashlib
import re
from dataclasses import dataclass
from typing import Any

import orjson

from pulsepay.core.db import Connection, fetch_one
from pulsepay.core.errors import AppError, IdempotencyConflict

_VALID_KEY = re.compile(r"[\x21-\x7e]{1,255}")


@dataclass(slots=True, frozen=True)
class StoredResponse:
    status: int
    body: bytes
    replayed: bool = False


def validate_key(key: str) -> str:
    if not _VALID_KEY.fullmatch(key):
        raise AppError(
            "Idempotency-Key must be 1-255 printable ASCII characters without spaces",
            code="INVALID_IDEMPOTENCY_KEY",
        )
    return key


def hash_payload(payload: dict[str, Any]) -> str:
    return hashlib.sha256(orjson.dumps(payload, option=orjson.OPT_SORT_KEYS)).hexdigest()


async def begin(conn: Connection, scope: str, key: str, request_hash: str) -> StoredResponse | None:
    """Claim the key. Returns the earlier response if this request was already handled."""
    claimed = await conn.fetchval(
        """INSERT INTO idempotency_keys (scope, key, request_hash) VALUES ($1, $2, $3)
           ON CONFLICT DO NOTHING RETURNING true""",
        scope,
        key,
        request_hash,
    )
    if claimed:
        return None
    row = await fetch_one(
        conn,
        """SELECT request_hash, response_status, response_body FROM idempotency_keys
           WHERE scope = $1 AND key = $2""",
        scope,
        key,
    )
    if row["request_hash"] != request_hash:
        raise IdempotencyConflict("Idempotency-Key was already used with a different payload")
    return StoredResponse(row["response_status"], row["response_body"].encode(), replayed=True)


async def complete(
    conn: Connection, scope: str, key: str, status: int, body: dict[str, Any]
) -> StoredResponse:
    encoded = orjson.dumps(body)
    await conn.execute(
        """UPDATE idempotency_keys SET response_status = $3, response_body = $4
           WHERE scope = $1 AND key = $2""",
        scope,
        key,
        status,
        encoded.decode(),
    )
    return StoredResponse(status, encoded)
