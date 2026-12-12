-- Ledgerline schema
--
-- Two "worlds" live in this one Postgres database:
--   public.*     -> OUR system: payments, ledger, idempotency keys, outbox, recon
--   processor.*  -> a FAKE external card processor. We only touch it through
--                   app/processor.py, in its own transactions, the way you'd
--                   call a real third party over the network.

-- ---------------------------------------------------------------------------
-- Ledger: accounts, journal entries, ledger lines (double-entry)
-- ---------------------------------------------------------------------------

CREATE TABLE accounts (
    id          TEXT PRIMARY KEY,                -- e.g. 'merchant:m_123', 'platform:fee_revenue'
    type        TEXT NOT NULL CHECK (type IN ('asset', 'liability', 'revenue', 'expense')),
    currency    CHAR(3) NOT NULL DEFAULT 'USD',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Accounts the platform itself owns.
INSERT INTO accounts (id, type) VALUES
    ('platform:processor_receivable', 'asset'),    -- money the processor owes us
    ('platform:bank_cash',            'asset'),    -- money actually in our bank
    ('platform:fee_revenue',          'revenue');  -- our cut of each payment

CREATE TABLE payments (
    id              UUID PRIMARY KEY,
    merchant_id     TEXT NOT NULL,
    amount_cents    BIGINT NOT NULL CHECK (amount_cents > 0),
    fee_cents       BIGINT NOT NULL CHECK (fee_cents >= 0 AND fee_cents < amount_cents),
    currency        CHAR(3) NOT NULL,
    status          TEXT NOT NULL CHECK (status IN (
                        'created', 'unknown', 'authorized', 'captured',
                        'settled', 'refunded', 'failed', 'canceled')),
    failure_reason  TEXT,
    settled_at      TIMESTAMPTZ,                  -- set when the processor's money reaches our bank
    version         INT NOT NULL DEFAULT 0,       -- bumped on every state change
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX payments_status_updated_idx ON payments (status, updated_at);

-- Audit log: every state change, forever.
CREATE TABLE payment_events (
    id           BIGSERIAL PRIMARY KEY,
    payment_id   UUID NOT NULL REFERENCES payments(id),
    from_status  TEXT NOT NULL,
    to_status    TEXT NOT NULL,
    reason       TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX payment_events_payment_idx ON payment_events (payment_id);

CREATE TABLE journal_entries (
    id           UUID PRIMARY KEY,
    ref          TEXT NOT NULL UNIQUE,            -- e.g. 'capture:<payment_id>'; makes posting idempotent
    payment_id   UUID REFERENCES payments(id),
    description  TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX journal_entries_payment_idx ON journal_entries (payment_id);

-- Convention: positive amount = debit, negative amount = credit.
-- Every journal entry's lines must sum to exactly zero.
CREATE TABLE ledger_lines (
    id            BIGSERIAL PRIMARY KEY,
    entry_id      UUID NOT NULL REFERENCES journal_entries(id),
    account_id    TEXT NOT NULL REFERENCES accounts(id),
    amount_cents  BIGINT NOT NULL CHECK (amount_cents <> 0),
    currency      CHAR(3) NOT NULL DEFAULT 'USD',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ledger_lines_account_idx ON ledger_lines (account_id);
CREATE INDEX ledger_lines_entry_idx ON ledger_lines (entry_id);

-- Rule 1: an entry must balance. Checked at COMMIT (deferred), so you can
-- insert the lines one at a time inside a transaction.
CREATE FUNCTION check_entry_balanced() RETURNS trigger AS $$
DECLARE
    total BIGINT;
BEGIN
    SELECT COALESCE(SUM(amount_cents), 0) INTO total
    FROM ledger_lines WHERE entry_id = NEW.entry_id;
    IF total <> 0 THEN
        RAISE EXCEPTION 'journal entry % is unbalanced: lines sum to % cents', NEW.entry_id, total
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER ledger_lines_balanced
    AFTER INSERT ON ledger_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION check_entry_balanced();

-- Rule 2: the ledger is append-only. Mistakes are fixed with a new
-- reversing entry, never by editing history.
CREATE FUNCTION forbid_ledger_mutation() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'ledger is append-only: % on % is not allowed', TG_OP, TG_TABLE_NAME
        USING ERRCODE = 'insufficient_privilege';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER ledger_lines_immutable
    BEFORE UPDATE OR DELETE ON ledger_lines
    FOR EACH ROW EXECUTE FUNCTION forbid_ledger_mutation();

CREATE TRIGGER journal_entries_immutable
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION forbid_ledger_mutation();

-- ---------------------------------------------------------------------------
-- Idempotency keys
-- ---------------------------------------------------------------------------

CREATE TABLE idempotency_keys (
    scope          TEXT NOT NULL,                 -- e.g. 'POST /payments'
    key            TEXT NOT NULL,                 -- client-supplied Idempotency-Key header
    request_hash   TEXT NOT NULL,                 -- same key + different body = client bug
    status         TEXT NOT NULL CHECK (status IN ('in_progress', 'completed')),
    lock_token     UUID,                          -- which request currently owns this key
    locked_at      TIMESTAMPTZ,                   -- NULL = nobody is working on it
    resource_id    UUID,                          -- e.g. the payment this key created
    response_code  INT,
    response_body  JSONB,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);

-- ---------------------------------------------------------------------------
-- Transactional outbox (events -> webhooks)
-- ---------------------------------------------------------------------------

CREATE TABLE outbox (
    id               BIGSERIAL PRIMARY KEY,
    event_id         UUID NOT NULL UNIQUE,
    event_type       TEXT NOT NULL,
    payload          JSONB NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead')),
    attempts         INT NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at     TIMESTAMPTZ
);
CREATE INDEX outbox_pending_idx ON outbox (next_attempt_at) WHERE status = 'pending';

-- ---------------------------------------------------------------------------
-- Reconciliation
-- ---------------------------------------------------------------------------

CREATE TABLE recon_runs (
    id            BIGSERIAL PRIMARY KEY,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    checked       INT NOT NULL,
    break_count   INT NOT NULL
);

CREATE TABLE recon_breaks (
    id          BIGSERIAL PRIMARY KEY,
    run_id      BIGINT NOT NULL REFERENCES recon_runs(id),
    payment_id  UUID,
    kind        TEXT NOT NULL,      -- status_mismatch | amount_mismatch | settlement_mismatch | ...
    detail      JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- The fake external processor's own records. Pretend you can't see this.
-- ---------------------------------------------------------------------------

CREATE SCHEMA processor;

CREATE TABLE processor.charges (
    id            TEXT PRIMARY KEY,               -- 'ch_...'
    merchant_ref  UUID NOT NULL UNIQUE,           -- our payment id = their idempotency key
    amount_cents  BIGINT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('authorized', 'captured', 'declined', 'refunded', 'voided')),
    decline_code  TEXT,
    settled       BOOLEAN NOT NULL DEFAULT false,
    settled_at    TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
