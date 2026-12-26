-- Blinkut Checkout Service schema
-- Phase 3: Saga coordinator, idempotency, order state machine

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Orders: saga state machine for each checkout.
-- Status transitions: PENDING → AWAITING_PAYMENT → CONFIRMED / CANCELLED
CREATE TABLE IF NOT EXISTS orders (
    id             VARCHAR(64) PRIMARY KEY,
    reservation_id VARCHAR(64) NOT NULL,
    status         VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, AWAITING_PAYMENT, CONFIRMED, CANCELLED
    total_cents    INTEGER NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmed_at   TIMESTAMPTZ NULL,
    cancelled_at   TIMESTAMPTZ NULL,
    cancellation_reason VARCHAR(255) NULL,
    version        INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_orders_reservation_id
    ON orders(reservation_id);

CREATE INDEX IF NOT EXISTS idx_orders_status
    ON orders(status);

-- Idempotency keys: cache responses so replaying the same Idempotency-Key
-- returns the identical response without side effects.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key         VARCHAR(128) PRIMARY KEY,
    order_id    VARCHAR(64) NULL,
    status_code INTEGER NOT NULL,
    response    JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires
    ON idempotency_keys(expires_at);

-- Outbox table: checkout events (OrderCreated, OrderConfirmed, OrderCancelled)
-- written in same transaction as order row; relay publishes to Redis Streams.
CREATE TABLE IF NOT EXISTS outbox (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(32) NOT NULL,
    aggregate_id  VARCHAR(64) NOT NULL,
    event_type    VARCHAR(64) NOT NULL,
    payload       JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ NULL,
    stream        VARCHAR(128) NOT NULL,
    entry_id      VARCHAR(64) NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox(created_at) WHERE published_at IS NULL;

-- Processed events for consumer idempotency (webhook consumers).
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     VARCHAR(128) PRIMARY KEY,
    stream       VARCHAR(128) NOT NULL,
    entry_id     VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_processed_events_stream
    ON processed_events(stream);
