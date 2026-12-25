from typing import Any

from pulsepay.core.db import Connection, fetch_one
from pulsepay.core.errors import NotFound


async def get_account(conn: Connection, account_id: int) -> dict[str, Any]:
    row = await conn.fetchrow(
        "SELECT id, kind, name, balance_cents, updated_at FROM accounts WHERE id = $1", account_id
    )
    if row is None:
        raise NotFound(f"Account {account_id} does not exist", code="ACCOUNT_NOT_FOUND")
    return dict(row)


async def list_tenants(conn: Connection) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        """SELECT t.id, t.name, t.wallet_account_id, a.balance_cents, t.webhook_url
           FROM tenants t JOIN accounts a ON a.id = t.wallet_account_id ORDER BY t.id"""
    )
    return [dict(row) for row in rows]


async def require_tenant(conn: Connection, tenant_id: int) -> None:
    if not await conn.fetchval("SELECT 1 FROM tenants WHERE id = $1", tenant_id):
        raise NotFound(f"Tenant {tenant_id} does not exist", code="TENANT_NOT_FOUND")


async def system_balance(conn: Connection) -> dict[str, Any]:
    """Total of every balance against the money that ever entered the system.

    One statement, so one snapshot: a transfer in flight can never be seen half done.
    """
    row = await fetch_one(
        conn,
        """SELECT
             (SELECT sum(balance_cents) FROM accounts)::bigint AS total_cents,
             (SELECT sum(amount_cents) FROM ledger_entries WHERE kind = 'FUNDING')::bigint
               AS funded_cents,
             (SELECT balance_cents FROM accounts WHERE kind = 'PLATFORM_FEE_ESCROW')
               AS fee_escrow_cents""",
    )
    total, funded = row["total_cents"] or 0, row["funded_cents"] or 0
    return {
        "total_cents": total,
        "funded_cents": funded,
        "drift_cents": total - funded,
        "fee_escrow_cents": row["fee_escrow_cents"] or 0,
    }
