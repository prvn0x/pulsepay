# PulsePay architecture

`web` (nginx, React) → `api` → PostgreSQL ← `batch-worker`, `webhook-worker` → tenant endpoints. PostgreSQL is the only source of truth. Redis holds caches and telemetry; losing it loses no money or events.

## Key decisions

- **Money.** Integer cents, row locks in ascending account order (fee escrow last), `CHECK (balance_cents >= 0)` and a double-entry ledger. The 1% fee comes out of the payout: the recipient gets the amount minus the fee.
- **Idempotency.** The key commits in the same transaction as the transfer. Concurrent retries queue on it, then read the stored response.
- **Batches.** One `payout_batches` row is queue, checkpoint and progress report. A worker locks it, commits one chunk (rows, money, events, file offset), then serves the next tenant. Files are fully read before anything is paid, so the newest `updated_at` wins. Settled payouts are final.
- **Webhooks.** Events are written in the payout's transaction (outbox) and delivered at least once, signed. Each tenant has its own lane and concurrency limit. Failures back off (about two hours; 30 s in the demo compose file), then wait as `DEAD` for replay. A retry is dropped once a newer state was attempted, and events carry a `version`.
- **Reads.** Payouts page by keyset on an immutable id. Analytics reads 5-minute rollups behind a 2-second cache that one caller refreshes for all.
- **No Temporal or broker.** Each is another system to keep consistent with the ledger in little memory. The outbox is where a broker would attach.

## If the worker is force-killed mid-job

PostgreSQL rolls back the open chunk and releases the batch lock. The restarted worker, or a replica, continues from the last committed offset; no lease has to expire. At most one chunk is redone and none is applied twice. A killed webhook worker may resend events it had not recorded, with the same event id. `scripts/verify.py` kills both and audits the ledger.

## What breaks first at 100×

1. **Webhook throughput**, about 1,000/s per worker: shard lanes by payout, then add a broker.
2. **The single escrow row**, which serialises settlement: split it into sub-accounts summed on read.
3. **Table growth**: monthly partitions, and dropping delivered events.
4. **25 connections** (17 used): PgBouncer, with lane locks on a direct connection.

## Left out on purpose

Tenant authentication, webhook URL management, secret encryption at rest, idempotency-key expiry, and object storage for uploads.
