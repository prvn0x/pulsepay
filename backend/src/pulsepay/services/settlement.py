"""Phase two of a batch: CREATED payouts are paid or failed.

Money, payout states, analytics and webhook events move in one transaction. Settlement starts
only after the whole file is ingested, so when an external_ref appears twice in a file the
newest row is the one that gets paid, wherever it is.
"""

import uuid
from collections import defaultdict
from dataclasses import dataclass

import asyncpg

from pulsepay.core.db import Connection
from pulsepay.core.metrics import PAYOUTS
from pulsepay.domain.money import platform_fee

_FINALISE = """
WITH finalised AS (
    UPDATE payouts p SET
        status = CASE WHEN d.paid THEN 'SETTLED' ELSE 'FAILED' END,
        fee_cents = CASE WHEN d.paid THEN d.fee ELSE 0 END,
        failure_reason = CASE WHEN d.paid THEN NULL ELSE 'INSUFFICIENT_FUNDS' END,
        journal_id = CASE WHEN d.paid THEN $4::uuid END,
        version = p.version + 1,
        processed_at = now()
    FROM unnest($1::bigint[], $2::boolean[], $3::bigint[]) AS d(id, paid, fee)
    WHERE p.id = d.id
    RETURNING p.*
)
INSERT INTO webhook_events (tenant_id, payout_id, payout_version, event_type, data)
SELECT tenant_id, id, version, 'payout.' || lower(status), jsonb_build_object(
    'payout_id', id, 'external_ref', external_ref, 'status', status, 'version', version,
    'amount_cents', amount_cents, 'fee_cents', fee_cents,
    'recipient_account_id', recipient_account_id, 'failure_reason', failure_reason)
FROM finalised ORDER BY id
"""


@dataclass(slots=True)
class Plan:
    """What one chunk will do, worked out before anything is written."""

    paid: list[bool]
    fees: list[int]
    credits: dict[int, int]
    gross: dict[int, int]
    counts: dict[int, int]
    debit: int = 0
    fee_total: int = 0


def plan_settlement(payouts: list[tuple[int, int]], available: int) -> Plan:
    """Pay `(recipient, amount)` pairs in order while the wallet covers them.

    A payout the wallet cannot cover fails on its own; smaller ones after it may still fit.
    The fee comes out of the payout: the wallet is debited the amount, the recipient gets
    the amount minus 1%.
    """
    plan = Plan([], [], defaultdict(int), defaultdict(int), defaultdict(int))
    for recipient, amount in payouts:
        paid = amount <= available - plan.debit
        fee = platform_fee(amount) if paid else 0
        plan.paid.append(paid)
        plan.fees.append(fee)
        if paid:
            plan.debit += amount
            plan.fee_total += fee
            plan.credits[recipient] += amount - fee
            plan.gross[recipient] += amount
            plan.counts[recipient] += 1
    return plan


async def settle_chunk(conn: Connection, batch: asyncpg.Record, max_rows: int) -> bool:
    """Settle the next chunk. Returns True once the batch has nothing left to settle."""
    payouts = await conn.fetch(
        """SELECT id, recipient_account_id, amount_cents FROM payouts
           WHERE batch_id = $1 AND status = 'CREATED' AND id > $2
           ORDER BY id LIMIT $3 FOR NO KEY UPDATE""",
        batch["id"],
        batch["settle_cursor"],
        max_rows,
    )
    if not payouts:
        # A concurrent batch may have taken over the rows we waited for, leaving the page empty
        # although later ones remain.
        if await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM payouts WHERE batch_id = $1 AND status = 'CREATED')",
            batch["id"],
        ):
            return False
        await conn.execute(
            """UPDATE payout_batches SET status = 'COMPLETED', finished_at = clock_timestamp()
               WHERE id = $1""",
            batch["id"],
        )
        return True

    tenant_id = batch["tenant_id"]
    wallet_id = await conn.fetchval(
        "SELECT wallet_account_id FROM tenants WHERE id = $1", tenant_id
    )
    recipients = {row["recipient_account_id"] for row in payouts}
    # Ascending id order, as in transfers. The escrow is shared by every tenant, so it is
    # locked last and held only for the final statements.
    locked = await conn.fetch(
        """SELECT id, balance_cents FROM accounts WHERE id = ANY($1::bigint[])
           ORDER BY id FOR NO KEY UPDATE""",
        [wallet_id, *recipients],
    )
    balances = {row["id"]: row["balance_cents"] for row in locked}
    plan = plan_settlement(
        [(row["recipient_account_id"], row["amount_cents"]) for row in payouts], balances[wallet_id]
    )
    journal_id = uuid.uuid4()
    await conn.execute(_FINALISE, [row["id"] for row in payouts], plan.paid, plan.fees, journal_id)
    settled = sum(plan.paid)
    failed = len(payouts) - settled
    await _record_stats(conn, tenant_id, plan, settled, failed)
    await conn.execute(
        """UPDATE payout_batches SET
               settle_cursor = $2,
               payouts_settled = payouts_settled + $3,
               payouts_failed = payouts_failed + $4,
               failures = 0, last_error = NULL,
               last_worked_at = clock_timestamp()
           WHERE id = $1""",
        batch["id"],
        payouts[-1]["id"],
        settled,
        failed,
    )
    if settled:
        await _post(conn, journal_id, wallet_id, plan)
    PAYOUTS.labels("SETTLED").inc(settled)
    PAYOUTS.labels("FAILED").inc(failed)
    return False


async def _post(conn: Connection, journal_id: uuid.UUID, wallet_id: int, plan: Plan) -> None:
    escrow_id = await conn.fetchval("SELECT id FROM accounts WHERE kind = 'PLATFORM_FEE_ESCROW'")
    changes = {**plan.credits, wallet_id: -plan.debit}
    if plan.fee_total:
        changes[escrow_id] = plan.fee_total
    ids, amounts = list(changes), list(changes.values())
    await conn.execute(
        """INSERT INTO ledger_entries (journal_id, kind, account_id, amount_cents)
           SELECT $1, 'SETTLEMENT', e.id, e.amount
           FROM unnest($2::bigint[], $3::bigint[]) AS e(id, amount)""",
        journal_id,
        ids,
        amounts,
    )
    await conn.execute(
        """UPDATE accounts a SET balance_cents = a.balance_cents + e.amount, updated_at = now()
           FROM unnest($1::bigint[], $2::bigint[]) AS e(id, amount)
           WHERE a.id = e.id AND a.id <> $3""",
        ids,
        amounts,
        escrow_id,
    )
    if plan.fee_total:
        await conn.execute(
            """UPDATE accounts SET balance_cents = balance_cents + $2, updated_at = now()
               WHERE id = $1""",
            escrow_id,
            plan.fee_total,
        )


async def _record_stats(
    conn: Connection, tenant_id: int, plan: Plan, settled: int, failed: int
) -> None:
    await conn.execute(
        """INSERT INTO payout_stats_5m AS s
               (tenant_id, bucket, settled_count, settled_cents, failed_count)
           VALUES ($1, date_bin('5 minutes', now(), 'epoch'), $2, $3, $4)
           ON CONFLICT (tenant_id, bucket) DO UPDATE SET
               settled_count = s.settled_count + EXCLUDED.settled_count,
               settled_cents = s.settled_cents + EXCLUDED.settled_cents,
               failed_count = s.failed_count + EXCLUDED.failed_count""",
        tenant_id,
        settled,
        plan.debit,
        failed,
    )
    if plan.gross:
        recipients = list(plan.gross)
        await conn.execute(
            """INSERT INTO recipient_stats_5m AS s
                   (tenant_id, bucket, recipient_account_id, settled_count, settled_cents)
               SELECT $1, date_bin('5 minutes', now(), 'epoch'), r.id, r.count, r.cents
               FROM unnest($2::bigint[], $3::bigint[], $4::bigint[]) AS r(id, count, cents)
               ORDER BY r.id
               ON CONFLICT (tenant_id, bucket, recipient_account_id) DO UPDATE SET
                   settled_count = s.settled_count + EXCLUDED.settled_count,
                   settled_cents = s.settled_cents + EXCLUDED.settled_cents""",
            tenant_id,
            recipients,
            [plan.counts[r] for r in recipients],
            [plan.gross[r] for r in recipients],
        )
