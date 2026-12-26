-- Blinkut Inventory Service schema
-- Phase 1: source of truth per store and product

CREATE TABLE IF NOT EXISTS stores (
    store_id   VARCHAR(64) PRIMARY KEY,
    name       VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS products (
    product_id  VARCHAR(64) PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Source of truth: available stock per store + product.
-- `version` enables optimistic concurrency on releases/refunds.
CREATE TABLE IF NOT EXISTS inventory_on_hand (
    store_id    VARCHAR(64) NOT NULL,
    product_id  VARCHAR(64) NOT NULL,
    on_hand     INTEGER NOT NULL DEFAULT 0,
    version     INTEGER NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);

-- Reservations with TTL. PENDING → CONFIRMED / RELEASED / EXPIRED.
CREATE TABLE IF NOT EXISTS reservations (
    id          VARCHAR(64) PRIMARY KEY,
    store_id    VARCHAR(64) NOT NULL,
    product_id  VARCHAR(64) NOT NULL,
    qty         INTEGER NOT NULL,
    status      VARCHAR(16) NOT NULL DEFAULT 'PENDING', -- PENDING, CONFIRMED, RELEASED, EXPIRED
    ttl_at      TIMESTAMPTZ NOT NULL,
    version     INTEGER NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_reservations_store_product_status
    ON reservations(store_id, product_id, status);

CREATE INDEX IF NOT EXISTS idx_reservations_ttl
    ON reservations(ttl_at) WHERE status = 'PENDING';

-- Outbox table: every mutation writes its event here in the same transaction.
-- Relay publishes to Redis Streams and marks published_at.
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

-- Processed events for consumer idempotency (read model / downstream consumers).
CREATE TABLE IF NOT EXISTS processed_events (
    event_id   VARCHAR(128) PRIMARY KEY,
    stream     VARCHAR(128) NOT NULL,
    entry_id   VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_processed_events_stream
    ON processed_events(stream);

-- Extension for UUID generation.
CREATE EXTENSION IF NOT EXISTS pgcrypto;
