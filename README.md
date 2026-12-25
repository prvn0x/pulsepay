# PulsePay

Multi-tenant bulk payouts with signed webhooks. Python 3.12 (FastAPI, asyncpg), PostgreSQL 16, Redis 7, React.
Design notes are in [ARCHITECTURE.md](ARCHITECTURE.md).

## Run

```bash
docker compose up --build
```

- Dashboard: http://localhost:8080
- API and OpenAPI docs: http://localhost:8000/docs

Migrations and demo data are applied on first start. Use `API_PORT` and `WEB_PORT` to change ports, and
`docker compose down -v` to start over.

| Demo data | Ids |
|---|---|
| Tenants | `1` Acme, `2` Globex, `3` Initech (only $50,000, so large batches produce failures) |
| Tenant wallets | accounts `101`, `102`, `103` |
| Recipients | accounts `1001` to `3000`, $1,000 each |
| `platform_fee_escrow` | account `1` |

## Try a 500k-row batch

```bash
python3 scripts/generate_csv.py --rows 500000 --out payouts-500k.csv
curl -F file=@payouts-500k.csv http://localhost:8000/tenants/1/payout-batches
```

Or upload it in the dashboard. The file contains newer and stale duplicates and malformed rows. Use `--prefix` to
generate a file of new payouts. On an Apple silicon laptop, reading took about 15 s and settling about 20 s;
the roughly one million webhooks then drain at about 1,000 per second.

## Verify

```bash
python3 scripts/verify.py   # against the running stack; kills both workers and audits the ledger
make test                   # unit and integration tests; needs uv and Docker
make lint
```

## API

| Endpoint | Purpose |
|---|---|
| `POST /transfers` | Wallet transfer. Requires `Idempotency-Key` |
| `GET /accounts/:id`, `GET /system/balance` | Balances. `drift_cents` must be 0 |
| `POST /tenants/:id/payout-batches` | Upload a CSV: multipart `file` or a raw `text/csv` body |
| `GET /tenants/:id/payout-batches/:batchId` | Progress. Add `/errors.csv` for the error report |
| `POST /tenants/:id/payout-batches/:batchId/retry` | Resume a batch that stopped with `FAILED` |
| `GET /tenants/:id/payouts` | `limit`, `status` and `cursor` |
| `GET /tenants/:id/analytics` | Last 24 hours |
| `GET /tenants/:id/webhooks/events` | Permanently failed events |
| `POST /tenants/:id/webhooks/events/:eventId/replay` | Replay one, or `/events/replay-all` |
| `PUT /mock-webhook/:tenantId/mode` | `{"mode": "200" \| "500" \| "delay"}` |
| `GET /metrics` | Prometheus metrics. Workers expose theirs on port 9100 |

Webhook receivers verify `X-PulsePay-Signature: t=<unix>,v1=<hex>`, where the digest is HMAC-SHA256 of `<t>.<body>`
with the tenant's secret, and should ignore an event whose `data.version` is not newer than what they hold.

## CSV rules

- Required columns in any order: `external_ref`, `recipient_account_id`, `amount_cents`, `updated_at`.
  Timestamps are ISO 8601, read as UTC when they have no offset.
- `external_ref` is unique per tenant. A row changes a payout only if its `updated_at` is strictly newer and the payout is
  not settled.
- Every other row is counted. Invalid and stale rows are in the error report; exact repeats are only counted.
- A batch is `FAILED` only after the same chunk fails five times. Resume it with `/retry`; uploading the file again does
  not adopt its unpaid rows, because they are unchanged.
- `updated_at` is taken as given, so a date far in the future blocks later corrections to that payout.
- A webhook endpoint that takes longer than 5 seconds has failed that attempt, so the 10s mode exercises timeouts and
  retries. Compose gives up after 6 attempts, about 30 s, so failed events can be seen quickly; the code defaults retry for
  about two hours. Set `WEBHOOK_MAX_ATTEMPTS` and `WEBHOOK_BACKOFF_BASE_S` to change that.

## Good to know

- The webhook burst's test events go ahead of the tenant's own backlog, so its latency shows isolation between tenants and
  not how much that tenant had queued.
- Mock endpoint modes live in Redis and return to 200 if it restarts.
- Analytics are normally at most 2 seconds old. With several API replicas, a reader can get an older entry (up to 60 seconds)
  while another replica refreshes it. `generated_at` tells the age.

## Layout

```
backend/src/pulsepay/
  api/         HTTP routes, errors, request telemetry
  core/        configuration, database, cache, logging, metrics
  domain/      pure rules: money, CSV parsing, signatures
  services/    use cases and their SQL
  workers/     batch worker and webhook dispatcher
  migrations/  SQL, applied in order
frontend/src/  dashboard
scripts/       CSV generator, end-to-end verification
```
