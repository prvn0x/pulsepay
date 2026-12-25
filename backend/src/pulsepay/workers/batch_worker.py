"""Processes payout batches one chunk at a time.

A chunk is one transaction that starts by locking its batch row. The lock is the lease: when
a worker dies, PostgreSQL drops the connection, rolls the chunk back and frees the row, so
another worker continues from the last committed checkpoint. No timeouts to tune, and no
zombie worker can commit after losing its lease.
"""

import asyncio
import logging
import time

import asyncpg
from prometheus_client import start_http_server

from pulsepay.core.config import Settings
from pulsepay.core.db import CONTENDED, UNAVAILABLE, Connection, Database
from pulsepay.core.logging import bind
from pulsepay.core.metrics import CHUNK_FAILURES, CHUNK_LATENCY
from pulsepay.services.batches import batch_path, discard_file, sweep_files
from pulsepay.services.ingestion import ingest_chunk
from pulsepay.services.settlement import settle_chunk
from pulsepay.workers.runtime import pause, stop_on_signal

logger = logging.getLogger(__name__)

_CONTENTION_DELAY_S = 5.0

# Only a tenant's oldest unfinished batch is eligible, and the least recently served tenant
# goes first. One tenant's 500k rows therefore cannot starve another tenant's ten.
_CLAIM = """
SELECT b.* FROM payout_batches b
WHERE b.status IN ('QUEUED', 'INGESTING', 'SETTLING') AND b.next_run_at <= now()
  AND NOT EXISTS (
      SELECT 1 FROM payout_batches older
      WHERE older.tenant_id = b.tenant_id AND older.seq < b.seq
        AND older.status IN ('QUEUED', 'INGESTING', 'SETTLING'))
ORDER BY b.last_worked_at LIMIT 1
FOR NO KEY UPDATE OF b SKIP LOCKED
"""


class BatchWorker:
    def __init__(self, db: Database, settings: Settings) -> None:
        self._db = db
        self._settings = settings

    async def run_once(self) -> bool:
        """Process one chunk of one batch. Returns False when there is nothing to do."""
        batch: asyncpg.Record | None = None

        async def work(conn: Connection) -> tuple[bool, bool]:
            nonlocal batch
            batch = await conn.fetchrow(_CLAIM)
            if batch is None:
                return False, False
            if batch["status"] == "SETTLING":
                return True, await settle_chunk(conn, batch, self._settings.settle_chunk_rows)
            path = batch_path(self._settings.upload_dir, batch["id"])
            return True, await ingest_chunk(conn, batch, path, self._settings.ingest_chunk_rows)

        started = time.perf_counter()
        try:
            found, phase_done = await self._db.transact(work)
        except Exception as exc:
            # ValueError: asyncpg reports unusable arguments as an InterfaceError too, but that
            # is the batch's fault and must not look like an outage.
            outage = isinstance(exc, UNAVAILABLE) and not isinstance(exc, ValueError)
            if batch is None or outage:
                raise
            await self._record_failure(batch, exc)
            return True
        if not found or batch is None:
            return False

        phase = "settle" if batch["status"] == "SETTLING" else "ingest"
        CHUNK_LATENCY.labels(phase).observe(time.perf_counter() - started)
        if phase_done:
            with bind(batch_id=str(batch["id"]), tenant_id=batch["tenant_id"]):
                logger.info("batch phase finished", extra={"phase": phase})
            if phase == "ingest":
                discard_file(self._settings.upload_dir, batch["id"])
        return True

    async def _record_failure(self, batch: asyncpg.Record, exc: Exception) -> None:
        """Back off. Give up after repeated failures of one chunk, unless it was only contention."""
        CHUNK_FAILURES.inc()
        contended = isinstance(exc, CONTENDED)
        with bind(batch_id=str(batch["id"]), tenant_id=batch["tenant_id"]):
            logger.error("batch chunk failed", exc_info=exc)
        async with self._db.connection() as conn:
            await conn.execute(
                """UPDATE payout_batches SET
                       failures = failures + $4,
                       last_error = $2,
                       next_run_at = now() + $5::float8 * interval '1 second',
                       last_worked_at = now(),
                       status = CASE WHEN failures + $4 >= $3 THEN 'FAILED' ELSE status END,
                       finished_at = CASE WHEN failures + $4 >= $3 THEN now() END
                   WHERE id = $1 AND status IN ('QUEUED', 'INGESTING', 'SETTLING')""",
                batch["id"],
                f"{type(exc).__name__}: {exc}"[:500],
                self._settings.batch_max_failures,
                0 if contended else 1,
                _CONTENTION_DELAY_S if contended else 2.0 ** batch["failures"],
            )

    async def loop(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                busy = await self.run_once()
            except Exception:
                logger.exception("worker iteration failed")
                await pause(stop, 1.0)
                continue
            if not busy:
                await pause(stop, self._settings.worker_poll_interval_s)


async def main(settings: Settings) -> None:
    start_http_server(settings.metrics_port)
    db = await Database.connect(
        settings.database_url,
        size=settings.worker_pool_size,
        app_name="pulsepay-worker",
        acquire_timeout_s=settings.pool_acquire_timeout_s,
    )
    stop = stop_on_signal()
    await sweep_files(db, settings.upload_dir)
    worker = BatchWorker(db, settings)
    logger.info("batch worker started", extra={"concurrency": settings.worker_concurrency})
    try:
        async with asyncio.TaskGroup() as group:
            for _ in range(settings.worker_concurrency):
                group.create_task(worker.loop(stop))
    finally:
        await db.close()
        logger.info("batch worker stopped")
