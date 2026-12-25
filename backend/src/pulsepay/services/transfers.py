import uuid
from datetime import UTC, datetime
from typing import Any

from pulsepay.core.db import Connection, Database
from pulsepay.core.errors import AppError, NotFound, Unprocessable
from pulsepay.core.metrics import TRANSFERS
from pulsepay.services import idempotency
from pulsepay.services.idempotency import StoredResponse

SCOPE = "transfers"


async def create_transfer(
    db: Database, *, key: str, from_account_id: int, to_account_id: int, amount_cents: int
) -> StoredResponse:
    request_hash = idempotency.hash_payload(
        {"from": from_account_id, "to": to_account_id, "amount": amount_cents}
    )

    async def work(conn: Connection) -> StoredResponse:
        if earlier := await idempotency.begin(conn, SCOPE, key, request_hash):
            return earlier
        try:
            body: dict[str, Any] = await _move(conn, from_account_id, to_account_id, amount_cents)
            status = 201
        except AppError as exc:
            # A rejection is an outcome too: a retry must see it, not a second evaluation.
            # `_move` only raises before its first write, so there is nothing to undo.
            body, status = exc.body(), exc.status
        return await idempotency.complete(conn, SCOPE, key, status, body)

    response = await db.transact(work)
    outcome = "replayed" if response.replayed else ("ok" if response.status == 201 else "rejected")
    TRANSFERS.labels(outcome).inc()
    return response


async def _move(conn: Connection, source: int, target: int, amount: int) -> dict[str, Any]:
    if source == target:
        raise Unprocessable("Cannot transfer to the same account", code="SAME_ACCOUNT")
    # Every writer locks accounts in ascending id order, so opposing transfers queue instead of
    # deadlocking. The escrow is the exception: settlement locks it last, so it must not be
    # locked here, not even on the way to rejecting the request.
    accounts = {
        row["id"]: row
        for row in await conn.fetch(
            """SELECT id, balance_cents FROM accounts
               WHERE id = ANY($1::bigint[]) AND kind <> 'PLATFORM_FEE_ESCROW'
               ORDER BY id FOR NO KEY UPDATE""",
            [source, target],
        )
    }
    for account_id in (source, target):
        if account_id not in accounts:
            if await conn.fetchval("SELECT 1 FROM accounts WHERE id = $1", account_id):
                raise Unprocessable(
                    "The fee escrow cannot take part in transfers", code="ESCROW_ACCOUNT"
                )
            raise NotFound(f"Account {account_id} does not exist", code="ACCOUNT_NOT_FOUND")
    if accounts[source]["balance_cents"] < amount:
        raise Unprocessable("Insufficient funds", code="INSUFFICIENT_FUNDS")

    transfer_id = uuid.uuid4()
    created_at = datetime.now(UTC)
    await conn.execute(
        """UPDATE accounts SET updated_at = now(), balance_cents = balance_cents
               + CASE WHEN id = $1 THEN -$3::bigint ELSE $3::bigint END
           WHERE id IN ($1, $2)""",
        source,
        target,
        amount,
    )
    await conn.execute(
        """INSERT INTO transfers (id, from_account_id, to_account_id, amount_cents, created_at)
           VALUES ($1, $2, $3, $4, $5)""",
        transfer_id,
        source,
        target,
        amount,
        created_at,
    )
    await conn.execute(
        """INSERT INTO ledger_entries (journal_id, kind, account_id, amount_cents)
           VALUES ($1, 'TRANSFER', $2, -$4::bigint), ($1, 'TRANSFER', $3, $4::bigint)""",
        transfer_id,
        source,
        target,
        amount,
    )
    return {
        "id": str(transfer_id),
        "from_account_id": source,
        "to_account_id": target,
        "amount_cents": amount,
        "status": "COMPLETED",
        "created_at": created_at.isoformat(),
    }
