import asyncio
import logging
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

import asyncpg

logger = logging.getLogger(__name__)

type Connection = asyncpg.Connection | asyncpg.pool.PoolConnectionProxy

RETRYABLE = (asyncpg.DeadlockDetectedError, asyncpg.SerializationError)
# Waiting too long for a lock or a statement says nothing about the work itself.
CONTENDED = (*RETRYABLE, asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError)
UNAVAILABLE = (
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.CannotConnectNowError,
    asyncpg.AdminShutdownError,
    asyncpg.TooManyConnectionsError,
    OSError,
)


async def fetch_one(conn: Connection, query: str, *args: object) -> asyncpg.Record:
    """For queries that always return a row, such as aggregates."""
    row = await conn.fetchrow(query, *args)
    if row is None:
        raise LookupError("query returned no row")
    return row


class Database:
    """A bounded connection pool plus the one transaction helper the code base uses."""

    def __init__(self, pool: asyncpg.Pool, acquire_timeout_s: float) -> None:
        self.pool = pool
        self._acquire_timeout_s = acquire_timeout_s

    @classmethod
    async def connect(
        cls, dsn: str, *, size: int, app_name: str, acquire_timeout_s: float = 10.0
    ) -> "Database":
        pool = await asyncpg.create_pool(
            dsn,
            min_size=1,
            max_size=size,
            command_timeout=60,
            server_settings={
                "application_name": app_name,
                "lock_timeout": "5s",
                "statement_timeout": "30s",
                # Frees locks held by a client that vanished without closing its socket.
                "idle_in_transaction_session_timeout": "30s",
                "tcp_keepalives_idle": "10",
                "tcp_keepalives_interval": "5",
                "tcp_keepalives_count": "3",
            },
        )
        return cls(pool, acquire_timeout_s)

    async def close(self) -> None:
        await self.pool.close()

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Connection]:
        async with self.pool.acquire(timeout=self._acquire_timeout_s) as conn:
            yield conn

    async def transact[T](self, work: Callable[[Connection], Awaitable[T]], attempts: int = 4) -> T:
        """Run `work` in one transaction, retrying the whole unit on deadlock."""
        for attempt in range(1, attempts + 1):
            try:
                async with self.connection() as conn, conn.transaction():
                    return await work(conn)
            except RETRYABLE as exc:
                if attempt == attempts:
                    raise
                logger.warning("transaction retried", extra={"reason": type(exc).__name__})
                await asyncio.sleep(random.uniform(0, 0.05 * 2**attempt))
        raise AssertionError("unreachable")
