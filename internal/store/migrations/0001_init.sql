-- Products and their stock. Stock for a product lives in exactly three
-- buckets: available (can be bought), reserved (held by a pending order) and
-- sold (paid). Checkout moves units available -> reserved, payment moves
-- reserved -> sold, and reservation expiry moves reserved -> available, so
-- available + reserved + sold only changes when stock is added.
CREATE TABLE products (
    id          BIGSERIAL   PRIMARY KEY,
    sku         TEXT        NOT NULL UNIQUE,
    name        TEXT        NOT NULL,
    price_paise BIGINT      NOT NULL CHECK (price_paise >= 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE inventory (
    product_id  BIGINT      PRIMARY KEY REFERENCES products (id),
    available   INTEGER     NOT NULL CHECK (available >= 0),
    reserved    INTEGER     NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    sold        INTEGER     NOT NULL DEFAULT 0 CHECK (sold >= 0),
    -- Bumped on every write; used by the optimistic strategy.
    version     BIGINT      NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    id              BIGSERIAL   PRIMARY KEY,
    customer_id     TEXT        NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('pending', 'paid', 'expired')),
    total_paise     BIGINT      NOT NULL CHECK (total_paise >= 0),
    -- Informational; uniqueness is enforced by idempotency_keys, whose rows
    -- expire after a retention period (a key may be reused after that).
    idempotency_key TEXT        NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL,
    paid_at         TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The expiry worker only ever scans pending orders by expiry time.
CREATE INDEX orders_pending_expiry_idx ON orders (expires_at) WHERE status = 'pending';

CREATE TABLE order_items (
    order_id         BIGINT  NOT NULL REFERENCES orders (id),
    product_id       BIGINT  NOT NULL REFERENCES products (id),
    qty              INTEGER NOT NULL CHECK (qty > 0),
    unit_price_paise BIGINT  NOT NULL CHECK (unit_price_paise >= 0),
    PRIMARY KEY (order_id, product_id)
);

-- One row per Idempotency-Key. Checkout inserts the row first (which makes a
-- concurrent duplicate wait on the primary key) and fills in the response
-- before committing, in the same transaction as the order. Other sessions
-- therefore never see a row without its response.
CREATE TABLE idempotency_keys (
    key           TEXT        PRIMARY KEY,
    request_hash  TEXT        NOT NULL,
    response_code INTEGER,
    -- JSON (not JSONB) keeps the exact bytes, so a replay is byte-identical.
    response_body JSON,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idempotency_keys_created_idx ON idempotency_keys (created_at);

-- Payment provider events already processed, for replay protection.
CREATE TABLE payment_events (
    event_id    TEXT        PRIMARY KEY,
    order_id    BIGINT      NOT NULL REFERENCES orders (id),
    outcome     TEXT        NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: events are written in the same transaction as the
-- state change and published later by the relay (at least once).
CREATE TABLE outbox_events (
    id             BIGSERIAL   PRIMARY KEY,
    aggregate_type TEXT        NOT NULL,
    aggregate_id   BIGINT      NOT NULL,
    event_type     TEXT        NOT NULL,
    payload        JSONB       NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ,
    attempts       INTEGER     NOT NULL DEFAULT 0,
    last_error     TEXT
);

CREATE INDEX outbox_unpublished_idx ON outbox_events (id) WHERE published_at IS NULL;
