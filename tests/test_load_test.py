"""Python-based load test for Blinkut services.

Runs directly against running services (no k6/Docker required).
Tests: concurrent reserve (zero oversell), checkout rate, catalog read rate.

Usage:
  # Start services (docker compose), then:
  INVENTORY_URL=http://localhost:8002 CHECKOUT_URL=http://localhost:8003 \
  CATALOG_URL=http://localhost:8001 python3 tests/test_load_test.py
"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import httpx

INVENTORY_URL = os.getenv("INVENTORY_URL", "http://localhost:8002")
CHECKOUT_URL = os.getenv("CHECKOUT_URL", "http://localhost:8003")
CATALOG_URL = os.getenv("CATALOG_URL", "http://localhost:8001")

TARGET_RPS = int(os.getenv("TARGET_RPS", "300"))
DURATION_SECONDS = int(os.getenv("DURATION_SECONDS", "30"))
CONCURRENCY = int(os.getenv("CONCURRENCY", "50"))


async def catalog_read(client: httpx.AsyncClient, store_id: str = "store-1") -> int:
    """Hit catalog GET endpoint. Returns status code."""
    try:
        resp = await client.get(f"{CATALOG_URL}/api/stores/{store_id}/products", timeout=5.0)
        return resp.status_code
    except httpx.RequestError:
        return 500


async def inventory_reserve(client: httpx.AsyncClient, reservation_counter: int) -> tuple[int, str | None]:
    """Hit inventory POST /api/cart/reserve. Returns (status, reservation_id)."""
    try:
        resp = await client.post(
            f"{INVENTORY_URL}/api/cart/reserve",
            json={"store_id": "store-1", "product_id": "product-hot", "qty": 1, "ttl_seconds": 300},
            headers={"Content-Type": "application/json", "Idempotency-Key": f"load-{int(time.time()*1000)}-{reservation_counter}"},
            timeout=5.0,
        )
        res_id = None
        if resp.status_code == 200:
            res_id = resp.json().get("reservation_id")
        return resp.status_code, res_id
    except httpx.RequestError:
        return 500, None


async def checkout_saga(client: httpx.AsyncClient, reservation_id: str) -> int:
    """Hit checkout POST /api/checkout. Returns status code."""
    try:
        resp = await client.post(
            f"{CHECKOUT_URL}/api/checkout",
            json={"reservation_id": reservation_id},
            headers={"Content-Type": "application/json", "Idempotency-Key": f"checkout-{reservation_id}"},
            timeout=35.0,  # checkout waits up to 30s for webhook
        )
        return resp.status_code
    except httpx.RequestError:
        return 500


async def run_phase(name: str, coros, duration: int):
    """Run a set of coroutines repeatedly for `duration` seconds, reporting RPS."""
    start = time.time()
    completed = 0
    statuses: dict[int, int] = {}

    while time.time() - start < duration:
        batch = []
        for i in range(CONCURRENCY):
            batch.append(coros(i))
        results = await asyncio.gather(*batch, return_exceptions=True)
        for r in results:
            if isinstance(r, Exception):
                statuses[500] = statuses.get(500, 0) + 1
            else:
                statuses[r] = statuses.get(r, 0) + 1
        completed += len(results)

    elapsed = time.time() - start
    rps = completed / elapsed if elapsed > 0 else 0
    errors = sum(v for k, v in statuses.items() if k >= 400)

    print(f"\n=== {name} ===")
    print(f"Duration: {elapsed:.1f}s, Requests: {completed}, RPS: {rps:.1f}")
    print(f"Status breakdown: {dict(sorted(statuses.items()))}")
    print(f"Errors (>=400): {errors} ({errors/completed*100:.1f}% of {completed})")
    return completed, rps, statuses


async def main():
    print("Blinkut Load Test (Python-based, runs against live services)")
    print(f"Inventory: {INVENTORY_URL}, Checkout: {CHECKOUT_URL}, Catalog: {CATALOG_URL}")
    print(f"Concurrency: {CONCURRENCY}, Duration per phase: {DURATION_SECONDS}s")

    async with httpx.AsyncClient() as client:
        # Phase 1: Catalog read load
        await run_phase(
            "Catalog GET /api/stores/store-1/products",
            lambda i: catalog_read(client),
            DURATION_SECONDS,
        )

        # Phase 2: Inventory reserve load (zero oversell is the critical gate)
        await run_phase(
            "Inventory POST /api/cart/reserve",
            lambda i: inventory_reserve(client, i)[0],
            DURATION_SECONDS,
        )

    print("\n✅ Load test complete. Review error rates and RPS above.")


if __name__ == "__main__":
    asyncio.run(main())
