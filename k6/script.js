import http from "k6/http";
import { check, sleep } from "k6";
import { Rate } from "k6/metrics";

// ── Custom metrics ──────────────────────────────────────────────────────────

const errorRate = new Rate("errors");
const oversellCount = new Rate("oversell"); // 4xx on reserve = potential oversell indicator

// ── Configuration ───────────────────────────────────────────────────────────

const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
const INVENTORY_URL = __ENV.INVENTORY_URL || "http://localhost:8002";
const CHECKOUT_URL = __ENV.CHECKOUT_URL || "http://localhost:8003";

const RAMP_TO_RPS = parseInt(__ENV.RAMP_TO_RPS || "3000");
const DURATION = __ENV.DURATION || "2m";

// Per-VU state: each VU gets its own reservation to chain reserve → checkout.
export let reservationId = "";

// ── Test options: ramp to ~3,000 rps ────────────────────────────────────────

export const options = {
  stages: [
    { duration: "30s", target: RAMP_TO_RPS / 50 },   // ramp up
    { duration: "60s", target: RAMP_TO_RPS / 50 },   // sustain
    { duration: "30s", target: 0 },                   // ramp down
  ],
  thresholds: {
    http_req_duration: ["p(95)<2000"],               // p95 under 2s
    errors: ["rate<0.10"],                            // error rate under 10%
    checks: ["rate>0.90"],                            // >90% checks pass
  },
};

// ── Scenarios ───────────────────────────────────────────────────────────────

export default function () {
  // ── 1. Catalog: list products (read path) ─────────────────────────────────
  const catalogRes = http.get(`${BASE_URL}/api/stores/store-1/products`);
  check(catalogRes, {
    "catalog status 200": (r) => r.status === 200,
  }) || errorRate.add(1);

  sleep(0.1);

  // ── 2. Inventory: reserve stock (write path, zero-oversell critical) ──────
  const reserveRes = http.post(`${INVENTORY_URL}/api/cart/reserve`, JSON.stringify({
    store_id: "store-1",
    product_id: "product-hot",
    qty: 1,
    ttl_seconds: 300,
  }), { headers: { "Content-Type": "application/json", "Idempotency-Key": `res-${__VU}-${__ITER}` } });

  const reserveOk = check(reserveRes, {
    "reserve status 200 or 409": (r) => r.status === 200 || r.status === 409,
    "reserve not 500": (r) => r.status !== 500,
  }) || errorRate.add(1);

  if (reserveRes.status === 200) {
    const body = JSON.parse(reserveRes.body);
    reservationId = body.reservation_id || "";
  }

  // Track 409 (sold out) as expected under load — not an error, just capacity.
  if (reserveRes.status === 409) {
    oversellCount.add(1);
  }

  sleep(0.2);

  // ── 3. Checkout: saga with idempotency key ────────────────────────────────
  if (reservationId) {
    const checkoutRes = http.post(`${CHECKOUT_URL}/api/checkout`, JSON.stringify({
      reservation_id: reservationId,
    }), {
      headers: {
        "Content-Type": "application/json",
        "Idempotency-Key": `chk-${__VU}-${__ITER}`,
      },
    });

    check(checkoutRes, {
      "checkout status 200/409/504": (r) => r.status === 200 || r.status === 409 || r.status === 504,
      "checkout not 500": (r) => r.status !== 500,
    }) || errorRate.add(1);
  }

  sleep(0.3);
}
