"""Applies migrations/*.sql in order, once each, and seeds demo data."""

import hashlib
import logging
import secrets
import uuid
from importlib import resources

import asyncpg

from pulsepay.core.config import Settings

logger = logging.getLogger(__name__)

_MIGRATION_LOCK = 7_265_001
ESCROW_ID = 1
FIRST_RECIPIENT_ID = 1_001
RECIPIENT_COUNT = 2_000
RECIPIENT_BALANCE = 100_000
TENANTS = (
    # id, name, wallet account, opening balance in cents
    (1, "Acme Corp", 101, 50_000_000_000),
    (2, "Globex", 102, 50_000_000_000),
    (3, "Initech (low funds)", 103, 5_000_000),
)


async def migrate(conn: asyncpg.Connection) -> None:
    await conn.execute("SELECT pg_advisory_lock($1)", _MIGRATION_LOCK)
    try:
        await conn.execute(
            """CREATE TABLE IF NOT EXISTS schema_migrations (
                   name TEXT PRIMARY KEY, sha256 TEXT NOT NULL,
                   applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"""
        )
        rows = await conn.fetch("SELECT name, sha256 FROM schema_migrations")
        applied: dict[str, str] = {row["name"]: row["sha256"] for row in rows}
        directory = resources.files("pulsepay") / "migrations"
        files = [f for f in directory.iterdir() if f.name.endswith(".sql")]
        for file in sorted(files, key=lambda f: f.name):
            sql = file.read_text()
            digest = hashlib.sha256(sql.encode()).hexdigest()
            if file.name in applied:
                if applied[file.name] != digest:
                    raise RuntimeError(f"{file.name} changed after it was applied")
                continue
            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute(
                    "INSERT INTO schema_migrations (name, sha256) VALUES ($1, $2)",
                    file.name,
                    digest,
                )
            logger.info("migration applied", extra={"migration": file.name})
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", _MIGRATION_LOCK)


async def seed(conn: asyncpg.Connection, receiver_base_url: str) -> None:
    async with conn.transaction():
        # Serialises concurrent seeders; the second one then sees the escrow account.
        await conn.execute("SELECT pg_advisory_xact_lock($1)", _MIGRATION_LOCK)
        if await conn.fetchval("SELECT 1 FROM accounts WHERE id = $1", ESCROW_ID):
            return
        await conn.execute(
            """INSERT INTO accounts (id, kind, name)
               VALUES ($1, 'PLATFORM_FEE_ESCROW', 'platform_fee_escrow')""",
            ESCROW_ID,
        )
        for tenant_id, name, wallet_id, balance in TENANTS:
            await conn.execute(
                """INSERT INTO accounts (id, kind, name, balance_cents)
                   VALUES ($1, 'MERCHANT', $2, $3)""",
                wallet_id,
                f"{name} wallet",
                balance,
            )
            await conn.execute(
                """INSERT INTO tenants (id, name, wallet_account_id, webhook_url, webhook_secret)
                   VALUES ($1, $2, $3, $4, $5)""",
                tenant_id,
                name,
                wallet_id,
                f"{receiver_base_url}/mock-webhook/{tenant_id}",
                f"whsec_{secrets.token_hex(24)}",
            )
        await conn.execute(
            """INSERT INTO accounts (id, kind, name, balance_cents)
               SELECT n, 'RECIPIENT', 'Recipient ' || n, $3
               FROM generate_series($1::bigint, $1::bigint + $2::bigint - 1) AS n""",
            FIRST_RECIPIENT_ID,
            RECIPIENT_COUNT,
            RECIPIENT_BALANCE,
        )
        await conn.execute(
            """INSERT INTO ledger_entries (journal_id, kind, account_id, amount_cents)
               SELECT $1, 'FUNDING', id, balance_cents FROM accounts WHERE balance_cents > 0""",
            uuid.uuid4(),
        )
    logger.info("demo data seeded")


async def run(settings: Settings) -> None:
    conn = await asyncpg.connect(settings.database_url, timeout=30)
    try:
        await migrate(conn)
        await seed(conn, settings.mock_receiver_base_url)
    finally:
        await conn.close()
