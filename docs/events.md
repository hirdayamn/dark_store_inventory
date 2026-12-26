# Blinkut Event Schemas

All events are versioned, carry an idempotency key, and are ordered per product/store.
Published to Redis Streams via the outbox pattern (same Postgres transaction as the
business row, then relayed to the stream).

Stream naming convention: `inventory:store:{store_id}:product:{product_id}` for
inventory-scoped events; `order:events`, `payment:events`, `notifications` for
cross-service events.

Common envelope:

```json
{
  "event_id": "uuid",
  "event_type": "InventoryReserved",
  "version": 1,
  "occurred_at": "2026-12-22T20:00:00Z",
  "correlation_id": "uuid",
  "idempotency_key": "uuid",
  "ordering_key": "store:{store_id}:product:{product_id}",
  "payload": { ... }
}
```

## InventoryReserved

Stream: `inventory:store:{store_id}:product:{product_id}`
Payload:
- reservation_id (string)
- store_id (string)
- product_id (string)
- qty (integer)
- ttl_at (ISO-8601)

## InventoryReleased

Stream: `inventory:store:{store_id}:product:{product_id}`
Payload:
- reservation_id (string)
- reason (string: "ttl_expired" | "payment_failed" | "checkout_cancelled")

## OrderCreated

Stream: `order:events`
Payload:
- order_id (string)
- reservation_id (string)
- status (string: "PENDING")

## OrderConfirmed

Stream: `order:events`
Payload:
- order_id (string)

## OrderCancelled

Stream: `order:events`
Payload:
- order_id (string)
- reason (string)

## PaymentReceived

Stream: `payment:events`
Payload:
- order_id (string)
- amount (number)
- ts (ISO-8601)
- signature (string)

## PaymentFailed

Stream: `payment:events`
Payload:
- order_id (string)
- reason (string)

## StockUpdated

Stream: `inventory:store:{store_id}:product:{product_id}`
Payload:
- store_id (string)
- product_id (string)
- on_hand (integer)

Used by the catalog read model to refresh available stock within seconds.

## Consumer contract

- Consumers use Redis Streams consumer groups (one group per service).
- Each event is processed idempotently: check `processed_events` table in Postgres by
  `event_id` before applying; skip if already processed.
- On success: `XACK` the message. On failure: leave unacked for retry or move to DLQ.
- Replay: consumers can rebuild read model state by reading from stream ID `0` or a
  saved checkpoint.
