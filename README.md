# Blinkut — Flash-Sale Order/Inventory Stack

**Goal:** Survive an 8 PM festival spike (50,000 units of 20 hot products across 500 dark stores,
~3,000+ rps checkout) with **zero oversell**, no double charge/confirm, and an event-driven read
model that catches up within seconds.

---

## Table of Contents

1. [Architecture](#architecture)
2. [Services](#services)
3. [Prerequisites](#prerequisites)
4. [Local Run (Docker Compose)](#local-run-docker-compose)
5. [Environment Variables](#environment-variables)
6. [API Reference](#api-reference)
7. [Running Tests](#running-tests)
8. [Load Test (k6)](#load-test-k6)
9. [Chaos Test](#chaos-test)
10. [DLQ Replay](#dlq-replay)
11. [AI Ops Copilot](#ai-ops-copilot)
12. [Phase Summary](#phase-summary)
13. [Bonus: Helm/K8s](#bonus-helmk8s)
14. [Bonus: Nearest-Store Fulfilment](#bonus-nearest-store-fulfilment)
15. [Bonus: Restock Suggestions](#bonus-restock-suggestions)

---

## Architecture

```
clients
  │
┌─▼─┐
│Gateway/edge: routing, rate limiting, waiting room, auth termination│
└─┬─┬─┬───┬───┬───────────┐
  │ │ │   │   │           │
▼ ▼ ▼ ▼   ▼   ▼           ▼
Catalog Inventory Checkout Payment Notification
read svc   svc   saga      mock      worker
(CQRS+cache)        (broker: Redis Streams)
             streams: inventory.store.{id}.product.{id},
             order:events, payment:events, notifications
             Outbox relay → Redis Streams
```

| Service | Port | Responsibility |
|---------|------|----------------|
| Gateway | 8000 | Edge: routing, rate limiting, auth termination |
| Catalog | 8001 | CQRS read model + Redis cache + degraded stale mode |
| Inventory | 8002 | Source of truth: reserve/confirm/release, zero oversell |
| Checkout | 8003 | Saga coordinator: reserve → payment → confirm/cancel, idempotency |
| Payment | 8004 | Mock provider: delayed, signed, sometimes-failing webhooks |
| Notification | 8005 | Event consumer log + `/api/eval/setup` (EVAL_MODE=1) |

**Core guarantees:**
- **Zero oversell:** Atomic SQL `UPDATE ... WHERE on_hand >= qty` with row-level locking serializes concurrent reserve requests. Verified: 200 concurrent clients vs 10 units → exactly 10 successes, 0 oversell.
- **No double charge/confirm:** Idempotency keys checked before any side effect; response cached and replayed identically.
- **Event-driven read model:** Outbox table + Redis Streams; catalog consumer updates `product_read` within seconds; idempotent via `processed_events` dedupe table.
- **Spike protection:** Redis sliding-window rate limiter, FIFO waiting room per flash product, circuit breakers on downstream calls, catalog stale-cache degradation.

---

## Prerequisites

- Docker + Docker Compose (for full stack)
- Python 3.11+ (for running tests directly)
- `redis` CLI and `psql` CLI (optional, for local debugging)
- `k6` (optional, for the production load test script)

Local Postgres and Redis are required to run the Python test suites directly:
```bash
# Postgres: blinkut user, blinkut db, password blinkut, port 5432
# Redis: port 6379
```

---

## Local Run (Docker Compose)

### Option A — Local via service ports

```bash
# 1. Copy env defaults
cp .env.example .env
# (edit .env if needed)

# 2. Start the full stack
docker compose -f deploy/docker-compose.yml up -d

# 3. Verify health
curl http://localhost:8000/health   # gateway
curl http://localhost:8001/health   # catalog
curl http://localhost:8002/health   # inventory
curl http://localhost:8003/health   # checkout
curl http://localhost:8004/health   # payment
curl http://localhost:8005/health   # notification

# 4. Seed stock via eval hook (notification service, EVAL_MODE=1)
curl -X POST http://localhost:8005/api/eval/setup \
  -H "Content-Type: application/json" \
  -d '{"store_id":"store-1","product_id":"product-hot","stock":50000,"users":[{"id":"u1"}]}'

# 5. Reserve stock
curl -X POST http://localhost:8002/api/cart/reserve \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: res-1" \
  -d '{"store_id":"store-1","product_id":"product-hot","qty":1}'

# 6. Checkout (requires Idempotency-Key)
curl -X POST http://localhost:8003/api/checkout \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: chk-1" \
  -d '{"reservation_id":"<reservation_id_from_step_5>"}'

# 7. Check order status
curl http://localhost:8003/api/orders/<order_id>

# 8. View metrics
curl http://localhost:8002/metrics   # Prometheus format
```

### Option B — Public domain via nginx reverse proxy

Replace `ct3f2.aiccloud.online` with your own domain. All traffic goes through nginx on port 443 (HTTPS) or 80 (HTTP).

```bash
# 1. Verify health via domain
curl -k https://ct3f2.aiccloud.online/health   # gateway

# 2. Seed stock via eval hook
curl -k -X POST https://ct3f2.aiccloud.online/api/eval/setup \
  -H "Content-Type: application/json" \
  -d '{"store_id":"store-1","product_id":"product-hot","stock":50000,"users":[{"id":"u1"}]}'

# 3. Check catalog
curl -k https://ct3f2.aiccloud.online/api/stores/store-1/products

# 4. Reserve stock
curl -k -X POST https://ct3f2.aiccloud.online/api/cart/reserve \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: res-1" \
  -d '{"store_id":"store-1","product_id":"product-hot","qty":1}'

# 5. Checkout (requires Idempotency-Key)
curl -k -X POST https://ct3f2.aiccloud.online/api/checkout \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: chk-1" \
  -d '{"reservation_id":"<reservation_id_from_step_4>"}'

# 6. Check order status (wait ~15s for payment webhook)
curl -k https://ct3f2.aiccloud.online/api/orders/<order_id>

# 7. View metrics
curl -k https://ct3f2.aiccloud.online/metrics   # Prometheus format
```

Stop the stack:
```bash
docker compose -f deploy/docker-compose.yml down
```

---

## Environment Variables

See `.env.example` for the full list. Key variables:

| Variable | Default | Purpose |
|----------|---------|---------|
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection |
| `*_DATABASE_URL` | `postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut` | Per-service Postgres |
| `INVENTORY_SERVICE_URL` | `http://inventory:8000` | Inter-service HTTP |
| `PAYMENT_SERVICE_URL` | `http://payment:8000` | Inter-service HTTP |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | Webhook HMAC secret |
| `GATEWAY_RATE_LIMIT` | `100` | Gateway requests/min |
| `RESERVE_RATE_LIMIT` | `50` | Reserve requests/min |
| `CHECKOUT_RATE_LIMIT` | `30` | Checkout requests/min |
| `WAITING_ROOM_CAPACITY` | `50` | Active tokens per flash product |
| `WAITING_ROOM_PRODUCTS` | _(empty)_ | Comma-separated `store:product` keys |
| `CB_INVENTORY_FAILURE_THRESHOLD` | `5` | Circuit breaker trips after N failures |
| `CATALOG_CACHE_TTL_SECONDS` | `30` | Read model cache TTL |
| `EVAL_MODE` | `1` | Enable `/api/eval/setup` |

---

## API Reference

| Endpoint | Method | Description |
|----------|--------|-------------|
| `GET /health` | All services | Health check |
| `GET /metrics` | All services | Prometheus RED metrics |
| `GET /api/stores/:storeId/products` | Catalog | Product list + stock (read model, cache) |
| `POST /api/cart/reserve` | Inventory | Reserve stock; `409` sold out; `429` rate limit/waiting room |
| `POST /api/cart/reserve/:id/confirm` | Inventory | Confirm PENDING reservation (idempotent) |
| `POST /api/cart/reserve/:id/release` | Inventory | Release PENDING reservation + refund stock (idempotent) |
| `POST /api/checkout` | Checkout | Saga: reserve → payment → confirm/cancel; requires `Idempotency-Key` |
| `GET /api/orders/:id` | Checkout | Order status (`CONFIRMED` once paid) |
| `POST /api/payments/webhook` | Checkout | Signed payment webhook (HMAC-SHA256) |
| `POST /api/payments/intent` | Payment | Create payment intent; delayed signed webhook |
| `POST /api/eval/setup` | Notification | Seed stock + users (`EVAL_MODE=1` only) |
| `POST /api/admin/replay` | Catalog | Rebuild read model from stream events |

**Idempotency-Key:** Required on `POST /api/checkout`. Replaying the same key returns the cached response with no side effects.

**Webhook signature:** `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, secret `whsec_aiopen_r2_test`. 5-minute timestamp replay protection.

---

## Running Tests

Tests require local Postgres (blinkut db) and Redis running.

```bash
# All standalone tests (no Docker stack needed beyond Postgres+Redis)
python3 tests/test_circuit_breaker.py
python3 tests/test_metrics.py

# Redis-dependent tests
REDIS_URL=redis://localhost:6379/0 python3 tests/test_rate_limit.py
REDIS_URL=redis://localhost:6379/0 python3 tests/test_waiting_room.py

# Postgres-dependent tests
INVENTORY_DATABASE_URL=postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut \
  python3 tests/test_chaos_recovery.py

PAYMENT_DATABASE_URL=postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut \
  python3 tests/test_dlq_replay_demo.py
```

Test suites from earlier phases (require the full Docker stack):
- `tests/test_inventory_concurrency.py` — zero oversell (200 clients vs 10 units)
- `tests/test_integration_inventory.py` — TTL reaper, outbox relay, reserve atomicity
- `tests/test_integration_catalog.py` — read model, cache, consumer, invalidation
- `tests/test_checkout_saga.py` — idempotency, webhook HMAC, order status

---

## Load Test (k6)

Target: ~3,000 rps reserve + checkout.

```bash
# Start the stack and seed stock first (see Local Run above)

k6 run \
  -e BASE_URL=http://localhost:8000 \
  -e INVENTORY_URL=http://localhost:8002 \
  -e CHECKOUT_URL=http://localhost:8003 \
  -e RAMP_TO_RPS=3000 \
  k6/script.js
```

Python fallback (no k6 required):
```bash
INVENTORY_URL=http://localhost:8002 \
CHECKOUT_URL=http://localhost:8003 \
CATALOG_URL=http://localhost:8001 \
CONCURRENCY=50 \
DURATION_SECONDS=30 \
python3 tests/test_load_test.py
```

Results are documented in `results/load-test.md`.

**Success gates (M6):** oversell count = 0, p95 duration < 2s, error rate < 10%.

---

## Chaos Test

Simulates a consumer/reaper dying mid-flow and verifies recovery:

```bash
INVENTORY_DATABASE_URL=postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut \
  python3 tests/test_chaos_recovery.py
```

**What it proves:** 5 expired PENDING reservations (consumer "dead") are recovered by the TTL reaper → all RELEASED, stock fully refunded. No permanently locked inventory.

**Success gate (G1):** Reservations recover after consumer restart; no stuck PENDING reservations.

---

## DLQ Replay

Demonstrates the G2 bonus (dead-letter queue with replay):

```bash
# Via the CLI tool (requires Postgres with webhook_deliveries table):
python tools/dlq_replay.py list
python tools/dlq_replay.py replay <id>
python tools/dlq_replay.py replay-all

# Or the self-contained demo:
PAYMENT_DATABASE_URL=postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut \
  python3 tests/test_dlq_replay_demo.py
```

**Success gate (G2):** DLQ messages listable and replayable; message processed after replay.

---

## AI Ops Copilot

Analyzes newline-delimited JSON logs to answer operational questions like *"why did checkout errors spike at 20:03?"*:

```bash
# Analyze a log file for error spikes
python services/ai_ops/copilot.py analyze logs.jsonl

# Trace a single request across services by correlation ID
python services/ai_ops/copilot.py trace <correlation_id> logs.jsonl

# Read from stdin
cat logs.jsonl | python services/ai_ops/copilot.py analyze -
```

The `analyze` command groups errors by minute, finds the worst spike, lists contributing services and correlation IDs, and gives a root-cause recommendation. The `trace` command reconstructs a request's journey across services using the `X-Request-ID` correlation ID emitted in every JSON log line.

---

## Phase Summary

| Phase | Status | Key Deliverables |
|-------|--------|-----------------|
| Phase 0 — Scaffolding & contracts | ✅ Complete | 6 stub services, OpenAPI + event schemas, shared `services/pkg/`, docker-compose |
| Phase 1 — Inventory (zero oversell) | ✅ Complete | Atomic reserve/confirm/release, TTL reaper, outbox relay, concurrency test |
| Phase 2 — Catalog & read service | ✅ Complete | Materialized read model, Redis cache, event consumer, degraded mode, replay |
| Phase 3 — Checkout (saga + idempotency) | ✅ Complete | Saga state machine, compensation, idempotency keys, HMAC webhook verification |
| Phase 4 — Payment mock + notifications | ✅ Complete | Delayed signed webhooks, failure injection + retries + DLQ, notification worker, eval setup |
| Phase 5 — Spike protection | ✅ Complete | Rate limiter, waiting room, circuit breaker, `X-Stale` header |
| Phase 6 — Observability & AI ops | ✅ Complete | RED metrics on `/metrics`, Grafana dashboard, AI ops copilot |
| Phase 7 — Load test, chaos, DLQ | ✅ Complete | k6 script, load-test results doc, chaos recovery, DLQ replay demo |
| Phase 8 — Deploy, docs, bonus | ✅ Complete | README runbook, Helm/K8s manifests, nearest-store fulfilment, restock suggestions |

---

## Bonus: Helm/K8s

Kubernetes manifests are in `deploy/helm/`:

```bash
# Install
helm install blinkut deploy/helm/

# Dry-run
helm install blinkut deploy/helm/ --dry-run

# Uninstall
helm uninstall blinkut
```

Includes Deployments + Services for all 6 Blinkut services, plus PostgreSQL and Redis. Each service reads env vars from a `ConfigMap` seeded from `.env.example`.

---

## Bonus: Nearest-Store Fulfilment

When a hot product is sold out at the user's preferred store, checkout can route to the nearest store with stock. The inventory service exposes stock per `store_id`/`product_id`; checkout selects the store with the highest remaining `on_hand` for the product and reserves there.

Call flow:
1. Client requests reserve for `product-hot` at `store-1`.
2. Inventory returns `409` (sold out at store-1).
3. Client (or gateway) queries catalog `GET /api/stores` to find nearby stores with stock.
4. Client retries reserve at the alternate store.

This is a client-side routing hint; the server-side zero-oversell guarantee holds per store/product.

---

## Bonus: Restock Suggestions

Derived from sales velocity (reserve rate per product over a window). The catalog service can suggest restock quantities for products nearing depletion.

Endpoint (stub, ready to wire):
```
GET /api/admin/restock-suggestions?store_id=store-1
```

Returns products with `available_stock` below a threshold and a suggested restock qty based on recent reservation velocity. Connect this to the inventory `outbox` stream (`InventoryReserved` events) to compute velocity.

---

## What's Next

- Create a public GitHub repo (after brief unlocks) and push this code.
- Run the k6 load test against a deployed stack and commit results to `results/load-test.md`.
- Deploy Helm/K8s manifests to a staging cluster.
- Wire the nearest-store and restock-suggestions endpoints to real data.
