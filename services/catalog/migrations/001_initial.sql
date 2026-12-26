-- Blinkut Catalog & Read Service schema
-- Phase 2: CQRS read model for product availability

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Materialized read model: available stock per store + product.
-- Updated by event consumers from Redis Streams (InventoryReserved, StockUpdated).
-- Served by GET /api/stores/:storeId/products.
CREATE TABLE IF NOT EXISTS product_read (
    store_id       VARCHAR(64) NOT NULL,
    product_id     VARCHAR(64) NOT NULL,
    name           VARCHAR(255) NOT NULL,
    available_stock INTEGER NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_product_read_store
    ON product_read(store_id);

-- Outbox table: catalog publishes StockUpdated events when stock changes
-- (e.g., after a consumer updates product_read, it can emit StockUpdated
-- for downstream services if needed). Kept for symmetry with other services.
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

-- Processed events for consumer idempotency.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     VARCHAR(128) PRIMARY KEY,
    stream       VARCHAR(128) NOT NULL,
    entry_id     VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_processed_events_stream
    ON processed_events(stream);
