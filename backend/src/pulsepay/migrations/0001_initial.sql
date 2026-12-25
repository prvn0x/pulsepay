-- Accounts hold money. The CHECK is the last line of defence against overdrafts.
-- The low fillfactor keeps balance updates on the same page (HOT), which matters for hot wallets.
CREATE TABLE accounts (
    id            BIGINT PRIMARY KEY,
    kind          TEXT        NOT NULL CHECK (kind IN ('MERCHANT', 'RECIPIENT', 'PLATFORM_FEE_ESCROW')),
    name          TEXT        NOT NULL,
    balance_cents BIGINT      NOT NULL DEFAULT 0 CHECK (balance_cents >= 0),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
) WITH (fillfactor = 50, autovacuum_vacuum_scale_factor = 0.02);

CREATE UNIQUE INDEX accounts_single_escrow ON accounts (kind) WHERE kind = 'PLATFORM_FEE_ESCROW';

CREATE TABLE tenants (
    id                BIGINT PRIMARY KEY,
    name              TEXT        NOT NULL,
    wallet_account_id BIGINT      NOT NULL UNIQUE REFERENCES accounts (id),
    webhook_url       TEXT        NOT NULL,
    webhook_secret    TEXT        NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only double-entry ledger. Entries of one journal sum to zero, except FUNDING,
-- which is money entering the system. Bulk settlement writes one net entry per account per chunk.
CREATE TABLE ledger_entries (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    journal_id   UUID        NOT NULL,
    kind         TEXT        NOT NULL CHECK (kind IN ('FUNDING', 'TRANSFER', 'SETTLEMENT')),
    account_id   BIGINT      NOT NULL,
    amount_cents BIGINT      NOT NULL CHECK (amount_cents <> 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ledger_entries_account ON ledger_entries (account_id, id);
CREATE INDEX ledger_entries_funding ON ledger_entries (id) WHERE kind = 'FUNDING';

CREATE TABLE transfers (
    id              UUID PRIMARY KEY,
    from_account_id BIGINT      NOT NULL REFERENCES accounts (id),
    to_account_id   BIGINT      NOT NULL REFERENCES accounts (id),
    amount_cents    BIGINT      NOT NULL CHECK (amount_cents > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_account_id <> to_account_id)
);

-- Written in the same transaction as the effect it protects.
CREATE TABLE idempotency_keys (
    scope           TEXT        NOT NULL,
    key             TEXT        NOT NULL,
    request_hash    TEXT        NOT NULL,
    response_status INT,
    response_body   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);

-- One row per uploaded file. It is the work queue, the checkpoint and the progress report:
-- the counters and offsets move in the same transaction as the rows they describe.
CREATE TABLE payout_batches (
    id               UUID PRIMARY KEY,
    seq              BIGINT GENERATED ALWAYS AS IDENTITY,
    tenant_id        BIGINT      NOT NULL REFERENCES tenants (id),
    status           TEXT        NOT NULL DEFAULT 'QUEUED'
                     CHECK (status IN ('QUEUED', 'INGESTING', 'SETTLING', 'COMPLETED', 'FAILED')),
    file_name        TEXT        NOT NULL,
    file_sha256      TEXT        NOT NULL,
    total_rows       INT         NOT NULL,
    byte_offset      BIGINT      NOT NULL DEFAULT 0,
    rows_processed   INT         NOT NULL DEFAULT 0,
    rows_accepted    INT         NOT NULL DEFAULT 0,
    rows_unchanged   INT         NOT NULL DEFAULT 0,
    rows_stale       INT         NOT NULL DEFAULT 0,
    rows_invalid     INT         NOT NULL DEFAULT 0,
    settle_cursor    BIGINT      NOT NULL DEFAULT 0,
    payouts_settled  INT         NOT NULL DEFAULT 0,
    payouts_failed   INT         NOT NULL DEFAULT 0,
    failures         INT         NOT NULL DEFAULT 0,
    last_error       TEXT,
    next_run_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_worked_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    ingested_at      TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ
);
CREATE INDEX payout_batches_tenant ON payout_batches (tenant_id, seq DESC);
CREATE INDEX payout_batches_active ON payout_batches (tenant_id, seq)
    WHERE status IN ('QUEUED', 'INGESTING', 'SETTLING');

CREATE TABLE batch_errors (
    batch_id UUID NOT NULL REFERENCES payout_batches (id) ON DELETE CASCADE,
    line_no  INT  NOT NULL,
    code     TEXT NOT NULL,
    message  TEXT NOT NULL,
    raw_row  TEXT NOT NULL,
    PRIMARY KEY (batch_id, line_no)
);

-- recipient_account_id has no foreign key on purpose: ingestion validates it, accounts are never
-- deleted, and a per-row key-share lock on hot accounts is not free at 500k rows.
CREATE TABLE payouts (
    id                   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id            BIGINT      NOT NULL,
    external_ref         TEXT        NOT NULL,
    batch_id             UUID        NOT NULL,
    recipient_account_id BIGINT      NOT NULL,
    amount_cents         BIGINT      NOT NULL CHECK (amount_cents > 0),
    fee_cents            BIGINT      NOT NULL DEFAULT 0 CHECK (fee_cents >= 0 AND fee_cents < amount_cents),
    status               TEXT        NOT NULL DEFAULT 'CREATED'
                         CHECK (status IN ('CREATED', 'SETTLED', 'FAILED')),
    failure_reason       TEXT,
    version              INT         NOT NULL DEFAULT 1,
    source_updated_at    TIMESTAMPTZ NOT NULL,
    journal_id           UUID,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at         TIMESTAMPTZ,
    CONSTRAINT payouts_tenant_ref UNIQUE (tenant_id, external_ref),
    CHECK ((status = 'SETTLED') = (journal_id IS NOT NULL))
) WITH (fillfactor = 85, autovacuum_vacuum_scale_factor = 0.05);
CREATE INDEX payouts_explorer ON payouts (tenant_id, id DESC);
-- Both of these states are rare in a settled table, where a filtered walk would read everything.
CREATE INDEX payouts_created ON payouts (tenant_id, id DESC) WHERE status = 'CREATED';
CREATE INDEX payouts_failed ON payouts (tenant_id, id DESC) WHERE status = 'FAILED';
CREATE INDEX payouts_to_settle ON payouts (batch_id, id) WHERE status = 'CREATED';

-- Transactional outbox, delivery queue and dead-letter store in one table.
CREATE TABLE webhook_events (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       BIGINT      NOT NULL,
    payout_id       BIGINT,
    payout_version  INT,
    burst_id        UUID,
    event_type      TEXT        NOT NULL,
    data            JSONB       NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING', 'DELIVERED', 'SUPERSEDED', 'DEAD')),
    attempts        INT         NOT NULL DEFAULT 0,
    replays         INT         NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_status     INT,
    last_error      TEXT,
    last_latency_ms INT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ
) WITH (fillfactor = 85, autovacuum_vacuum_scale_factor = 0.02);
CREATE INDEX webhook_events_due ON webhook_events (tenant_id, next_attempt_at, id) WHERE status = 'PENDING';
CREATE INDEX webhook_events_dead ON webhook_events (tenant_id, id DESC) WHERE status = 'DEAD';
CREATE INDEX webhook_events_payout ON webhook_events (payout_id, payout_version) WHERE payout_id IS NOT NULL;
CREATE INDEX webhook_events_burst ON webhook_events (burst_id) WHERE burst_id IS NOT NULL;

-- Analytics rollups, maintained by settlement so that reads never touch `payouts`.
CREATE TABLE payout_stats_5m (
    tenant_id     BIGINT      NOT NULL,
    bucket        TIMESTAMPTZ NOT NULL,
    settled_count BIGINT      NOT NULL,
    settled_cents BIGINT      NOT NULL,
    failed_count  BIGINT      NOT NULL,
    PRIMARY KEY (tenant_id, bucket)
) WITH (fillfactor = 70);

CREATE TABLE recipient_stats_5m (
    tenant_id            BIGINT      NOT NULL,
    bucket               TIMESTAMPTZ NOT NULL,
    recipient_account_id BIGINT      NOT NULL,
    settled_count        BIGINT      NOT NULL,
    settled_cents        BIGINT      NOT NULL,
    PRIMARY KEY (tenant_id, bucket, recipient_account_id)
) WITH (fillfactor = 70);
