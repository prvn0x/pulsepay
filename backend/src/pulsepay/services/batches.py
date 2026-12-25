"""Accepting payout CSV uploads and reporting on them."""

import asyncio
import contextlib
import hashlib
import os
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import orjson

from pulsepay.core.config import Settings
from pulsepay.core.db import Connection, Database
from pulsepay.core.errors import AppError, NotFound, PayloadTooLarge
from pulsepay.domain.payout_csv import MAX_LINE_BYTES, parse_header
from pulsepay.services import idempotency
from pulsepay.services.accounts import require_tenant
from pulsepay.services.idempotency import StoredResponse

_WRITE_BUFFER = 1024 * 1024
_ERRORS_PAGE = 5_000
_ORPHAN_AGE_S = 3_600  # far longer than an upload can take


@dataclass(slots=True, frozen=True)
class StoredFile:
    path: Path
    sha256: str
    total_rows: int


def batch_path(upload_dir: Path, batch_id: uuid.UUID) -> Path:
    return upload_dir / f"{batch_id}.csv"


async def store_upload(
    chunks: AsyncIterator[bytes], destination: Path, settings: Settings
) -> StoredFile:
    """Stream the upload to disk, checking limits as it goes. Memory use stays constant."""
    digest = hashlib.sha256()
    size = newlines = 0
    last_byte = b""
    head = b""
    buffer = bytearray()

    try:
        with destination.open("wb") as file:
            async for chunk in chunks:
                if not chunk:
                    continue
                size += len(chunk)
                newlines += chunk.count(b"\n")
                last_byte = chunk[-1:]
                if size > settings.max_upload_bytes:
                    raise PayloadTooLarge(f"File exceeds {settings.max_upload_bytes} bytes")
                # The header is line one, so it is not counted against the row limit.
                if newlines > settings.max_batch_rows + 1:
                    raise PayloadTooLarge(f"File exceeds {settings.max_batch_rows} rows")
                if len(head) < MAX_LINE_BYTES:
                    head += chunk[: MAX_LINE_BYTES - len(head)]
                digest.update(chunk)
                buffer += chunk
                if len(buffer) >= _WRITE_BUFFER:
                    await asyncio.to_thread(file.write, bytes(buffer))
                    buffer.clear()
            file.write(buffer)
            file.flush()
            await asyncio.to_thread(os.fsync, file.fileno())

        total_rows = newlines - 1 + (0 if last_byte == b"\n" else 1)
        parse_header(head.split(b"\n", 1)[0])
        if total_rows <= 0:
            raise AppError("CSV has no data rows", code="EMPTY_CSV")
        if total_rows > settings.max_batch_rows:
            raise PayloadTooLarge(f"File exceeds {settings.max_batch_rows} rows")
    except BaseException:
        await asyncio.to_thread(destination.unlink, missing_ok=True)
        raise
    return StoredFile(destination, digest.hexdigest(), total_rows)


async def create_batch(
    db: Database,
    settings: Settings,
    *,
    tenant_id: int,
    file_name: str,
    chunks: AsyncIterator[bytes],
    key: str | None,
) -> StoredResponse:
    async with db.connection() as conn:
        await require_tenant(conn, tenant_id)

    # The file is durable before the row that makes a worker look for it.
    batch_id = uuid.uuid4()
    stored = await store_upload(chunks, batch_path(settings.upload_dir, batch_id), settings)
    scope = f"payout-batches:{tenant_id}"

    async def work(conn: Connection) -> StoredResponse:
        if key and (earlier := await idempotency.begin(conn, scope, key, stored.sha256)):
            return earlier
        await conn.execute(
            """INSERT INTO payout_batches (id, tenant_id, file_name, file_sha256, total_rows)
               VALUES ($1, $2, $3, $4, $5)""",
            batch_id,
            tenant_id,
            file_name[:255],
            stored.sha256,
            stored.total_rows,
        )
        body = {
            "id": str(batch_id),
            "tenant_id": tenant_id,
            "status": "QUEUED",
            "total_rows": stored.total_rows,
        }
        if key:
            return await idempotency.complete(conn, scope, key, 202, body)
        return StoredResponse(202, orjson.dumps(body))

    try:
        response = await db.transact(work)
    except AppError:
        stored.path.unlink(missing_ok=True)
        raise
    if response.replayed:
        stored.path.unlink(missing_ok=True)
    return response


_BATCH_COLUMNS = """id, tenant_id, status, file_name, total_rows, rows_processed, rows_accepted,
    rows_unchanged, rows_stale, rows_invalid, payouts_settled, payouts_failed, last_error,
    created_at, started_at, ingested_at, finished_at"""


def _present(row: Any) -> dict[str, Any]:
    batch = dict(row)
    now = datetime.now(UTC)
    started, ingested = batch["started_at"], batch["ingested_at"]
    settled = batch["payouts_settled"] + batch["payouts_failed"]
    batch["ingest_rows_per_second"] = _rate(batch["rows_processed"], started, ingested or now)
    batch["settle_rows_per_second"] = _rate(settled, ingested, batch["finished_at"] or now)
    return batch


def _rate(count: int, start: datetime | None, end: datetime) -> int:
    if start is None or count == 0:
        return 0
    return round(count / max((end - start).total_seconds(), 0.001))


async def get_batch(conn: Connection, tenant_id: int, batch_id: uuid.UUID) -> dict[str, Any]:
    row = await conn.fetchrow(
        f"SELECT {_BATCH_COLUMNS} FROM payout_batches WHERE id = $1 AND tenant_id = $2",
        batch_id,
        tenant_id,
    )
    if row is None:
        raise NotFound(f"Batch {batch_id} does not exist", code="BATCH_NOT_FOUND")
    return _present(row)


async def list_batches(conn: Connection, tenant_id: int, limit: int) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f"""SELECT {_BATCH_COLUMNS} FROM payout_batches WHERE tenant_id = $1
            ORDER BY seq DESC LIMIT $2""",
        tenant_id,
        limit,
    )
    return [_present(row) for row in rows]


async def retry_batch(conn: Connection, tenant_id: int, batch_id: uuid.UUID) -> dict[str, Any]:
    """Resume a FAILED batch from its last checkpoint."""
    resumed = await conn.fetchval(
        """UPDATE payout_batches SET
               status = CASE WHEN ingested_at IS NULL THEN 'INGESTING' ELSE 'SETTLING' END,
               failures = 0, last_error = NULL, next_run_at = now(), finished_at = NULL
           WHERE id = $1 AND tenant_id = $2 AND status = 'FAILED' RETURNING true""",
        batch_id,
        tenant_id,
    )
    batch = await get_batch(conn, tenant_id, batch_id)
    if not resumed:
        raise AppError(
            f"Only FAILED batches can be retried; this one is {batch['status']}",
            code="NOT_RETRYABLE",
            status=409,
        )
    return batch


def _cell(value: str) -> str:
    # A leading formula character would be executed by spreadsheet software.
    if value[:1] in ("=", "+", "-", "@", "\t", "\r"):
        value = "'" + value
    return '"' + value.replace('"', '""') + '"'


async def error_report(db: Database, batch_id: uuid.UUID) -> AsyncIterator[bytes]:
    """Stream the report page by page, holding no connection while the client downloads."""
    yield b"line_number,error_code,error_message,raw_row\r\n"
    last_line = 0
    while True:
        async with db.connection() as conn:
            rows = await conn.fetch(
                """SELECT line_no, code, message, raw_row FROM batch_errors
                   WHERE batch_id = $1 AND line_no > $2 ORDER BY line_no LIMIT $3""",
                batch_id,
                last_line,
                _ERRORS_PAGE,
            )
        if not rows:
            return
        last_line = rows[-1]["line_no"]
        yield "".join(
            f"{r['line_no']},{r['code']},{_cell(r['message'])},{_cell(r['raw_row'])}\r\n"
            for r in rows
        ).encode()


def discard_file(upload_dir: Path, batch_id: uuid.UUID) -> None:
    with contextlib.suppress(OSError):
        batch_path(upload_dir, batch_id).unlink(missing_ok=True)


async def sweep_files(db: Database, upload_dir: Path) -> None:
    """Delete files orphaned by a crash. FAILED batches keep theirs, so they can be retried."""
    cutoff = time.time() - _ORPHAN_AGE_S
    async with db.connection() as conn:
        needed = {
            f"{row['id']}.csv"
            for row in await conn.fetch(
                """SELECT id FROM payout_batches
                   WHERE status IN ('QUEUED', 'INGESTING', 'FAILED') AND ingested_at IS NULL"""
            )
        }
    await asyncio.to_thread(_delete_orphans, upload_dir, needed, cutoff)


def _delete_orphans(upload_dir: Path, needed: set[str], cutoff: float) -> None:
    for path in upload_dir.glob("*.csv"):
        with contextlib.suppress(OSError):
            if path.name not in needed and path.stat().st_mtime < cutoff:
                path.unlink()
