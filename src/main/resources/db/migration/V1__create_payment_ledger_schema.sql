CREATE TABLE IF NOT EXISTS accounts (
    id          UUID           PRIMARY KEY,
    owner_name  VARCHAR(120)   NOT NULL,
    currency    VARCHAR(3)     NOT NULL,
    balance     NUMERIC(19, 4) NOT NULL,
    version     BIGINT         NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_accounts_non_negative_balance CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS transfers (
    id               UUID           PRIMARY KEY,
    idempotency_key  VARCHAR(128)   NOT NULL,
    from_account_id  UUID           NOT NULL REFERENCES accounts(id),
    to_account_id    UUID           NOT NULL REFERENCES accounts(id),
    amount           NUMERIC(19, 4) NOT NULL,
    currency         VARCHAR(3)     NOT NULL,
    description      VARCHAR(255),
    status           VARCHAR(32)    NOT NULL,
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_transfers_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT chk_transfers_positive_amount CHECK (amount > 0),
    CONSTRAINT chk_transfers_distinct_accounts CHECK (from_account_id <> to_account_id)
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id             UUID           PRIMARY KEY,
    transfer_id    UUID           NOT NULL REFERENCES transfers(id),
    account_id     UUID           NOT NULL REFERENCES accounts(id),
    entry_type     VARCHAR(10)    NOT NULL,
    amount         NUMERIC(19, 4) NOT NULL,
    currency       VARCHAR(3)     NOT NULL,
    balance_after  NUMERIC(19, 4) NOT NULL,
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_ledger_entries_type CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    CONSTRAINT chk_ledger_entries_positive_amount CHECK (amount > 0)
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_account_created
    ON ledger_entries (account_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_transfer
    ON ledger_entries (transfer_id);

CREATE TABLE IF NOT EXISTS idempotency_records (
    idempotency_key  VARCHAR(128) PRIMARY KEY,
    request_hash     VARCHAR(64)  NOT NULL,
    status           VARCHAR(24)  NOT NULL,
    response_status  INT,
    response_body    TEXT,
    transfer_id      UUID,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    expires_at       TIMESTAMPTZ  NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox_events (
    id              UUID         PRIMARY KEY,
    aggregate_type  VARCHAR(64)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(64)  NOT NULL,
    topic           VARCHAR(128) NOT NULL,
    partition_key   VARCHAR(128) NOT NULL,
    payload         TEXT         NOT NULL,
    status          VARCHAR(24)  NOT NULL DEFAULT 'PENDING',
    attempts        INT          NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_events_pending
    ON outbox_events (created_at ASC)
    WHERE status = 'PENDING';
