"""Phase one of a batch: CSV rows become CREATED payouts.

Everything here runs inside the caller's chunk transaction, including the file offset,
so a crash loses at most one uncommitted chunk and never applies one twice.
"""

from pathlib import Path

import asyncpg

from pulsepay.core.db import Connection
from pulsepay.core.metrics import BATCH_ROWS
from pulsepay.domain.payout_csv import (
    FileChunk,
    PayoutRow,
    RowError,
    latest_per_ref,
    parse_chunk,
    parse_header,
    read_chunk,
)

# Upsert rule: only a strictly newer row may change a payout, and a settled payout is final.
# A newer row for a FAILED payout is a fresh attempt. Rows are inserted in external_ref order
# so two transactions touching the same refs lock them in the same order.
_UPSERT = """
WITH applied AS (
    INSERT INTO payouts AS p
        (tenant_id, batch_id, external_ref, recipient_account_id, amount_cents, source_updated_at)
    SELECT $1, $2, r.external_ref, r.recipient, r.amount, r.updated_at
    FROM unnest($3::text[], $4::bigint[], $5::bigint[], $6::timestamptz[])
         AS r(external_ref, recipient, amount, updated_at)
    ORDER BY r.external_ref
    ON CONFLICT (tenant_id, external_ref) DO UPDATE SET
        batch_id = EXCLUDED.batch_id,
        recipient_account_id = EXCLUDED.recipient_account_id,
        amount_cents = EXCLUDED.amount_cents,
        source_updated_at = EXCLUDED.source_updated_at,
        status = 'CREATED',
        failure_reason = NULL,
        processed_at = NULL,
        version = p.version + 1
    WHERE p.source_updated_at < EXCLUDED.source_updated_at AND p.status <> 'SETTLED'
    RETURNING p.*
), announced AS (
    INSERT INTO webhook_events (tenant_id, payout_id, payout_version, event_type, data)
    SELECT tenant_id, id, version, 'payout.created', jsonb_build_object(
        'payout_id', id, 'external_ref', external_ref, 'status', status, 'version', version,
        'amount_cents', amount_cents, 'recipient_account_id', recipient_account_id)
    FROM applied ORDER BY id
)
SELECT external_ref FROM applied
"""


class BatchFileError(Exception):
    """The uploaded file cannot be read. Kept apart from OSError, which means a lost database."""


def _open_chunk(
    path: Path, batch: asyncpg.Record, max_rows: int
) -> tuple[FileChunk, tuple[int, ...]]:
    try:
        with path.open("rb") as file:
            header = file.readline()
            first_offset = file.tell()
        offset = batch["byte_offset"] or first_offset
        # Line 1 is the header, so data starts at line 2.
        chunk = read_chunk(path, offset, batch["rows_processed"] + 2, max_rows)
    except OSError as exc:
        raise BatchFileError(f"{type(exc).__name__}: {exc.strerror}") from exc
    return chunk, parse_header(header)


async def ingest_chunk(conn: Connection, batch: asyncpg.Record, path: Path, max_rows: int) -> bool:
    """Apply the next chunk. Returns True once the whole file has been ingested."""
    chunk, layout = _open_chunk(path, batch, max_rows)
    rows, errors = parse_chunk(chunk.lines, layout)
    rows, invalid_recipients = await _check_recipients(conn, batch["tenant_id"], rows)
    invalid = len(errors) + len(invalid_recipients)
    errors += invalid_recipients

    winners, stale_rows, unchanged = latest_per_ref(rows)
    stale = len(stale_rows)
    errors += [
        _error(row, "STALE_UPDATED_AT", "a newer row for this external_ref is in the same file")
        for row in stale_rows
    ]

    accepted: set[str] = set()
    if winners:
        applied = await conn.fetch(
            _UPSERT,
            batch["tenant_id"],
            batch["id"],
            [r.external_ref for r in winners],
            [r.recipient_account_id for r in winners],
            [r.amount_cents for r in winners],
            [r.updated_at for r in winners],
        )
        accepted = {row["external_ref"] for row in applied}
    if len(accepted) < len(winners):
        skipped = [row for row in winners if row.external_ref not in accepted]
        rejected, stale_in_db, unchanged_in_db = await _explain_skips(conn, batch, skipped)
        errors += rejected + stale_in_db
        invalid += len(rejected)
        stale += len(stale_in_db)
        unchanged += unchanged_in_db

    if errors:
        await conn.copy_records_to_table(
            "batch_errors",
            columns=["batch_id", "line_no", "code", "message", "raw_row"],
            records=[(batch["id"], e.line_no, e.code, e.message, e.raw) for e in errors],
        )
    await conn.execute(
        """UPDATE payout_batches SET
               status = CASE WHEN $2 THEN 'SETTLING' ELSE 'INGESTING' END,
               byte_offset = $3,
               rows_processed = rows_processed + $4,
               rows_accepted = rows_accepted + $5,
               rows_unchanged = rows_unchanged + $6,
               rows_stale = rows_stale + $7,
               rows_invalid = rows_invalid + $8,
               failures = 0, last_error = NULL,
               started_at = COALESCE(started_at, now()),
               ingested_at = CASE WHEN $2 THEN clock_timestamp() END,
               last_worked_at = clock_timestamp()
           WHERE id = $1""",
        batch["id"],
        chunk.at_end,
        chunk.next_offset,
        len(chunk.lines),
        len(accepted),
        unchanged,
        stale,
        invalid,
    )
    for outcome, count in (
        ("accepted", len(accepted)),
        ("unchanged", unchanged),
        ("stale", stale),
        ("invalid", invalid),
    ):
        BATCH_ROWS.labels(outcome).inc(count)
    return chunk.at_end


def _error(row: PayoutRow, code: str, message: str) -> RowError:
    return RowError(row.line_no, code, message, row.raw)


async def _check_recipients(
    conn: Connection, tenant_id: int, rows: list[PayoutRow]
) -> tuple[list[PayoutRow], list[RowError]]:
    payable = {
        row["id"]
        for row in await conn.fetch(
            """SELECT id FROM accounts
               WHERE id = ANY($1::bigint[]) AND kind <> 'PLATFORM_FEE_ESCROW'
                 AND id <> (SELECT wallet_account_id FROM tenants WHERE id = $2)""",
            list({row.recipient_account_id for row in rows}),
            tenant_id,
        )
    }
    valid, errors = [], []
    for row in rows:
        if row.recipient_account_id in payable:
            valid.append(row)
        else:
            errors.append(
                _error(row, "UNKNOWN_RECIPIENT", "recipient_account_id is not a payable account")
            )
    return valid, errors


async def _explain_skips(
    conn: Connection, batch: asyncpg.Record, skipped: list[PayoutRow]
) -> tuple[list[RowError], list[RowError], int]:
    """Say why the upsert left rows alone. It locked them, so they cannot have changed since."""
    current = {
        row["external_ref"]: row
        for row in await conn.fetch(
            """SELECT external_ref, status, source_updated_at, amount_cents, recipient_account_id
               FROM payouts WHERE tenant_id = $1 AND external_ref = ANY($2::text[])""",
            batch["tenant_id"],
            [row.external_ref for row in skipped],
        )
    }
    rejected: list[RowError] = []
    stale: list[RowError] = []
    unchanged = 0
    for row in skipped:
        existing = current[row.external_ref]
        if row.updated_at > existing["source_updated_at"]:
            rejected.append(
                _error(row, "ALREADY_SETTLED", "payout is settled and can no longer be changed")
            )
        elif (row.updated_at, row.amount_cents, row.recipient_account_id) == (
            existing["source_updated_at"],
            existing["amount_cents"],
            existing["recipient_account_id"],
        ):
            unchanged += 1
        else:
            stale.append(
                _error(row, "STALE_UPDATED_AT", "stored payout has the same or a newer updated_at")
            )
    return rejected, stale, unchanged
