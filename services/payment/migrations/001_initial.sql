-- Blinkut Payment Mock Service schema
-- Phase 4: Payment intent + delayed signed webhooks + failure injection

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Payment intents created by checkout service.
CREATE TABLE IF NOT EXISTS payment_intents (
    intent_id      VARCHAR(64) PRIMARY KEY,
    order_id       VARCHAR(64) NOT NULL,
    reservation_id VARCHAR(64) NOT NULL,
    amount_cents   INTEGER NOT NULL,
    status         VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, SENT, FAILED, CANCELLED
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    webhook_sent_at TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_payment_intents_order_id
    ON payment_intents(order_id);

CREATE INDEX IF NOT EXISTS idx_payment_intents_status
    ON payment_intents(status);

-- Webhook delivery attempts for retry tracking and DLQ.
CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    intent_id      VARCHAR(64) NOT NULL,
    order_id       VARCHAR(64) NOT NULL,
    attempt        INTEGER NOT NULL DEFAULT 1,
    status         VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, DELIVERED, FAILED, DLQ
    response_code  INTEGER NULL,
    error_message  TEXT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    next_retry_at  TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_retry
    ON webhook_deliveries(next_retry_at) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_dlq
    ON webhook_deliveries(created_at) WHERE status = 'DLQ';

-- Outbox table: payment events (PaymentReceived, PaymentFailed) → Redis Streams.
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
