"""Payout explorer and analytics reads."""

import base64
import binascii
from typing import Any

from pulsepay.core.db import Connection, fetch_one
from pulsepay.core.errors import AppError

STATUSES = ("CREATED", "SETTLED", "FAILED")


def encode_cursor(row_id: int) -> str:
    return base64.urlsafe_b64encode(f"v1:{row_id}".encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> int:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        version, _, row_id = base64.urlsafe_b64decode(padded).decode("ascii").partition(":")
        value = int(row_id)
    except (binascii.Error, ValueError):
        raise AppError("cursor is not valid", code="INVALID_CURSOR") from None
    if version != "v1" or not 0 < value < 2**63:
        raise AppError("cursor is not valid", code="INVALID_CURSOR")
    return value


async def list_payouts(
    conn: Connection, tenant_id: int, *, cursor: str | None, limit: int, status: str | None
) -> dict[str, Any]:
    """Newest first, by keyset on the immutable primary key.

    Rows arriving during a walk get higher ids, so they land before page one and cannot shift
    later pages. Every page costs the same, however deep.
    """
    before = decode_cursor(cursor) if cursor else 2**63 - 1
    # `status` is checked against STATUSES by the router. Inlining it lets the planner use
    # the partial indexes on created and failed payouts.
    status_filter = f"AND status = '{status}'" if status in STATUSES else ""
    rows = await conn.fetch(
        f"""SELECT id, external_ref, batch_id, recipient_account_id, amount_cents, fee_cents,
                   status, failure_reason, version, source_updated_at AS updated_at,
                   created_at, processed_at
            FROM payouts WHERE tenant_id = $1 AND id < $2 {status_filter}
            ORDER BY id DESC LIMIT $3""",
        tenant_id,
        before,
        limit + 1,
    )
    items = [dict(row) for row in rows[:limit]]
    return {
        "items": items,
        "next_cursor": encode_cursor(items[-1]["id"]) if len(rows) > limit else None,
    }


async def load_analytics(conn: Connection, tenant_id: int) -> dict[str, Any]:
    """Last 24 hours, from rollups. The window's oldest edge is rounded to 5 minutes."""
    since = await conn.fetchval(
        "SELECT date_bin('5 minutes', now() - interval '24 hours', 'epoch')"
    )
    totals = await fetch_one(
        conn,
        """SELECT COALESCE(sum(settled_count), 0)::bigint AS settled,
                  COALESCE(sum(settled_cents), 0)::bigint AS volume,
                  COALESCE(sum(failed_count), 0)::bigint AS failed
           FROM payout_stats_5m WHERE tenant_id = $1 AND bucket >= $2""",
        tenant_id,
        since,
    )
    top = await conn.fetch(
        """SELECT s.recipient_account_id, a.name, s.payout_count, s.volume_cents
           FROM (SELECT recipient_account_id, sum(settled_count)::bigint AS payout_count,
                        sum(settled_cents)::bigint AS volume_cents
                 FROM recipient_stats_5m WHERE tenant_id = $1 AND bucket >= $2
                 GROUP BY recipient_account_id
                 ORDER BY volume_cents DESC, recipient_account_id LIMIT 10) s
           JOIN accounts a ON a.id = s.recipient_account_id
           ORDER BY s.volume_cents DESC, s.recipient_account_id""",
        tenant_id,
        since,
    )
    finished = totals["settled"] + totals["failed"]
    return {
        "tenant_id": tenant_id,
        "window_start": since.isoformat(),
        "total_volume_cents": totals["volume"],
        "settled_count": totals["settled"],
        "failed_count": totals["failed"],
        "failure_rate": round(totals["failed"] / finished, 6) if finished else 0.0,
        "top_recipients": [dict(row) for row in top],
    }
