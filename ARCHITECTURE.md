# Blinkut — Architecture

Flash-sale order/inventory stack designed for 50,000 units of 20 hot products across 500 dark stores at ~3,000+ rps checkout, with **zero oversell**, no double charge/confirm, and event-driven read model catch-up within seconds.

---

## 1. System Diagram

```text
                                                                 clients
                                                                     │
                                                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                          Cloudflare / DNS (ct3f2.aiccloud.online)              │
└─────────────────────────────────────────────────────────────────────────────────┘
                                                                     │
                                                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         nginx reverse proxy (port 80/443)                      │
│  / → gateway:8000 | /api/stores/ → catalog:8001 | /api/cart/ → inventory:8002 │
│  /api/checkout → checkout:8003 | /api/orders/ → checkout:8003                  │
│  /api/payments/ → checkout:8003 | /api/eval/ → notification:8005               │
└─────────────────────────────────────────────────────────────────────────────────┘
                                                                     │
        ┌──────────┬──────────┬──────────┬──────────┬──────────┬──────────┐
        ▼          ▼          ▼          ▼          ▼          ▼          ▼
┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐
│ gateway │ │ catalog │ │ inventory│ │ checkout │ │ payment  │ │ notific- │
│  8000   │ │  8001   │ │  8002   │ │  8003   │ │  8004   │ │ ation   │
└─────────┘ └─────────┘ └─────────┘ └─────────┘ └─────────┘ └─────────┘
      │          │          │          │          │          │
      └──────────┴──────────┴──────────┴──────────┴──────────┘
                                                                     │
                          ┌────────────────────────────────┐          │
                          │        PostgreSQL 16           │          │
                          │  (per-service schema isolation)│          │
                          │  ┌─────────┐ ┌──────────┐    │          │
                          │  │ inventory│ │ catalog   │    │          │
                          │  │ checkout │ │ payment   │    │          │
                          │  │ notification│             │    │          │
                          │  └─────────┘ └──────────┘    │          │
                          └────────────────────────────────┘          │
                                                                     │
                          ┌────────────────────────────────┐          │
                          │         Redis 7                │ ◄────────┘
                          │  (cache, rate limiter,         │
                          │   waiting room, streams)       │
                          │                                │
                          │  Streams:                      │
                          │  inventory:store:{id}:product:{id}
                          │  order:events, payment:events  │
                          └────────────────────────────────┘
```

---

## 2. Service Responsibilities

| Service | Port | Role |
|---------|------|------|
| **Gateway** | 8000 | Edge routing, rate limiting, auth termination stub |
| **Catalog & Read** | 8001 | CQRS read model (`product_read`), Redis cache, degraded stale mode |
| **Inventory** | 8002 | Source of truth (`inventory_on_hand`), reserve/confirm/release, TTL reaper, outbox relay |
| **Checkout** | 8003 | Saga coordinator (reserve → payment → confirm/cancel), idempotency keys, payment webhook |
| **Payment (mock)** | 8004 | Delayed, signed, sometimes-failing webhooks with retry + DLQ |
| **Notification** | 8005 | Event consumer log, `/api/eval/setup` seeding hook |

---

## 3. Data Model

### Inventory Service (source of truth)

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `stores` | `store_id` PK, `name` | Store registry |
| `products` | `product_id` PK, `name` | Product registry |
| `inventory_on_hand` | `store_id`, `product_id` PK, `on_hand`, `version` | **Physical stock** — atomic decrement guard |
| `reservations` | `id` PK, `store_id`, `product_id`, `qty`, `status`, `ttl_at`, `version` | PENDING → CONFIRMED / RELEASED / EXPIRED |
| `outbox` | `id`, `aggregate_type`, `aggregate_id`, `event_type`, `payload`, `stream`, `published_at`, `entry_id` | Events → Redis Streams (no dual writes) |
| `processed_events` | `event_id`, `stream`, `entry_id` | Consumer idempotency dedupe |

### Catalog Service (read model)

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `product_read` | `store_id`, `product_id` PK, `name`, `available_stock`, `updated_at` | Materialized read model, updated by stream consumer |
| `outbox` | Same as inventory | Symmetry for future StockUpdated publishing |
| `processed_events` | Same as inventory | Consumer idempotency dedupe |

### Checkout Service (saga)

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `orders` | `id` PK, `reservation_id`, `status` (PENDING/AWAITING_PAYMENT/CONFIRMED/CANCELLED), `total_cents`, `version` | Saga state machine |
| `idempotency_keys` | `key` PK, `order_id`, `status_code`, `response`, `expires_at` | Idempotent checkout, cached responses |
| `outbox` | Same as inventory | Order events → Redis Streams |
| `processed_events` | Same as inventory | Consumer idempotency dedupe |

### Payment Service (mock)

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `payment_intents` | `id` PK, `order_id`, `reservation_id`, `amount_cents`, `status` | Payment intent records |
| `webhook_deliveries` | `id`, `intent_id`, `order_id`, `attempt`, `status`, `response_code`, `error_message`, `next_retry_at` | Delivery attempts + DLQ |
| `outbox` | Same as inventory | Payment events → Redis Streams |
| `processed_events` | Same as inventory | Consumer idempotency dedupe |

---

## 4. Core Flows

### M2 — Zero Oversell (Inventory)

```
Client POST /api/cart/reserve
    │
    ▼
Inventory: UPDATE inventory_on_hand
SET on_hand = on_hand - qty
WHERE on_hand >= qty
    │
    ├─ 0 rows affected → 409 sold out (atomic, row-level lock)
    │
    └─ 1 row affected → INSERT reservation PENDING
                                + INSERT outbox (InventoryReserved)
                                → all in ONE Postgres transaction
                                → relay publishes to Redis Stream
```

### M3 — Checkout Saga (Idempotent)

```
Client POST /api/checkout (Idempotency-Key)
    │
    ├─ Key exists? → Return cached response (no side effects)
    │
    ├─ Create order PENDING + outbox OrderCreated (same tx)
    ├─ Confirm reservation via inventory
    │    └─ Fail → order CANCELLED, outbox OrderCancelled
    ├─ Move order to AWAITING_PAYMENT
    ├─ Create payment intent via payment mock
    │    └─ Fail → release reservation, order CANCELLED
    ├─ Wait for webhook (30s timeout)
    │    └─ Timeout → release reservation, order CANCELLED
    │
    ▼
Webhook POST /api/payments/webhook (HMAC-SHA256 verified)
    ├─ PaymentReceived → order CONFIRMED, outbox OrderConfirmed
    └─ PaymentFailed → release reservation, order CANCELLED, outbox OrderCancelled
```

### M4 — Outbox + Event-Driven Read Model

```
Business mutation (reserve/confirm/release)
    │
    ├─ Write business row + outbox row in SAME Postgres transaction
    │
    └─ Outbox relay polls unpublished rows → XADD to Redis Stream
                                       │
                                       ▼
                          Catalog consumer (XREADGROUP + dedupe)
                                       │
                                       ▼
                          Update product_read (available_stock)
                                       │
                                       └─ Invalidate Redis cache
```

Replay: `POST /api/admin/replay` clears `product_read` and replays all stream events from entry ID "0".

---

## 5. Trade-Offs

### Redis Streams vs Kafka / Redpanda / RabbitMQ

| Factor | Decision | Rationale |
|--------|----------|-----------|
| **Broker** | Redis Streams | User choice; ops simplicity (single binary already needed for cache); per-stream ordering per product |
| **Ordering** | Per-product streams (`inventory:store:{id}:product:{id}`) | Natural ordering for stock mutations per product; no cross-product ordering needed |
| **Replay** | Manual from entry ID "0" | Less flexible than Kafka log compaction, but sufficient for eval scale (~3,000 rps, 20 hot products) |
| **Consumer groups** | `XREADGROUP` + `XACK` + `processed_events` table | Idempotent consumption; unacked messages redelivered on crash, dedupe prevents double-apply |

### In-Memory Saga State vs Redis Pub/Sub

| Factor | Decision | Rationale |
|--------|----------|-----------|
| **Webhook→checkout signaling** | `asyncio.Event` dict in memory | Simple, correct for single-instance |
| **Limitation** | Single-instance only | Documented; multi-instance would need Redis pub/sub per `order_id` |

### Sliding Window vs Fixed Window Rate Limiting

| Factor | Decision | Rationale |
|--------|----------|-----------|
| **Algorithm** | Redis sorted-set sliding window | No boundary burst (2× limit at window edges); smooth rate limiting |
| **Trade-off** | Slightly higher Redis ops per request | Acceptable at eval scale |

### Circuit Breaker Placement

| Factor | Decision | Rationale |
|--------|----------|-----------|
| **Where** | Checkout service (downstream calls) | Checkout makes sync HTTP calls to inventory/payment; circuit breaker fails fast instead of exhausting 30s payment timeout |
| **Catalog** | No circuit breaker needed | Catalog is event-driven (no sync HTTP to inventory); already serves stale cache on inventory outage |

### Cache Degradation

| Factor | Decision | Rationale |
|--------|----------|-----------|
| **DB unavailable** | Serve stale Redis cache with `X-Stale: true` | Catalog stays 200 during inventory/Postgres outage; stale data bounded by extended TTL (5 min) |

---

## 5. Concurrency Model

| Concern | Mechanism |
|---------|-----------|
| Zero oversell | `UPDATE ... WHERE on_hand >= qty` — Postgres row-level lock serializes concurrent decrements |
| No double confirm | Reservation status check before mutation (`status != 'PENDING'` → no-op) |
| No double charge | Idempotency key checked before any side effect; response cached atomically |
| No double release | Release checks `status == 'PENDING'` before refunding stock |
| TTL vs confirm race | Reaper does mark-RELEASED + refund + outbox in ONE transaction with `SELECT ... FOR UPDATE SKIP LOCKED` |
| Consumer idempotency | `processed_events` table (`event_id` + `stream` + `entry_id`) |

---

## 6. Spike Protection

| Mechanism | Implementation |
|-----------|---------------|
| Rate limiting | Redis sliding window per user/IP; `429 + Retry-After` |
| Waiting room | Redis FIFO token queue per flash product; capacity + TTL |
| Circuit breaker | CLOSED/OPEN/HALF_OPEN on inventory/payment HTTP calls |
| Cache degradation | Stale `X-Stale: true` when DB unavailable |

---

## 7. Observability

| Component | Implementation |
|-----------|---------------|
| Correlation ID | `X-Request-ID` middleware, echoed in response, in every JSON log line |
| Structured logs | JSON per line: `timestamp`, `service`, `level`, `correlation_id`, `message` |
| RED metrics | `blinkut_requests_total`, `blinkut_request_duration_seconds`, `blinkut_errors_total` on `/metrics` |
| Dashboard | Grafana JSON: request rate, error rate, p95 duration, per-service breakdown |
| AI ops copilot | `analyze` (worst error minute, root-cause recommendation) + `trace` (cross-service request path by correlation ID) |

---

## 8. Deployment

- **Local**: Docker Compose (Postgres 16, Redis 7, 6 FastAPI services)
- **Kubernetes**: Helm chart in `deploy/helm/` (Deployments, Services, ConfigMap, optional PVC)
- **Edge**: Cloudflare Tunnel or nginx reverse proxy with SSL

---

**Build date:** 2026-12-24  
**Stack:** Python FastAPI, SQLAlchemy/asyncpg, Redis Streams, PostgreSQL 16, Redis 7
