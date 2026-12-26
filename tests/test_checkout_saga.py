"""End-to-end test for checkout saga contract: idempotency, webhook signatures, order status."""

import hashlib
import hmac
import json
import os
import sys
import time

# Set env var BEFORE importing checkout modules (engine is created at import time)
os.environ["CHECKOUT_DATABASE_URL"] = "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut"

sys.path.insert(0, "services")

import httpx
from services.checkout.app.main import app
from services.checkout.app.database import SessionLocal
from services.checkout.app.models import Order, IdempotencyKey
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession


DATABASE_URL = "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut"


def make_signature(secret: str, timestamp: str, body: bytes) -> str:
    """Build an X-Signature header value per the contract."""
    signed_payload = f"{timestamp}.{body.decode('utf-8', errors='replace')}"
    sig = hmac.new(
        secret.encode("utf-8"), signed_payload.encode("utf-8"), hashlib.sha256
    ).hexdigest()
    return f"t={timestamp},v1={sig}"


async def setup_db():
    """Clear checkout tables for a clean test."""
    engine = create_async_engine(DATABASE_URL)
    async with engine.begin() as conn:
        await conn.execute(delete(Order))
        await conn.execute(delete(IdempotencyKey))
    await engine.dispose()


async def run_tests():
    await setup_db()

    # Use httpx with ASGI transport to avoid TestClient event loop issues
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:

        # 1. Missing idempotency key -> 400
        resp = await client.post("/api/checkout", json={"reservation_id": "res-1"})
        assert resp.status_code == 400, f"Expected 400, got {resp.status_code}: {resp.json()}"
        print("✅ Missing idempotency key -> 400")

        # 2. Checkout with idempotency key
        key = "idem-test-1"
        resp = await client.post(
            "/api/checkout",
            json={"reservation_id": "res-1"},
            headers={"Idempotency-Key": key},
        )
        print(f"Checkout response: {resp.status_code} {resp.json()}")

        # 3. Replay with same key -> same response (idempotency)
        resp2 = await client.post(
            "/api/checkout",
            json={"reservation_id": "res-1"},
            headers={"Idempotency-Key": key},
        )
        assert resp.status_code == resp2.status_code, "Idempotent replay should return same status"
        assert resp.json() == resp2.json(), "Idempotent replay should return same body"
        print("✅ Idempotent replay returns identical response")

        # 4. Webhook signature verification - valid signature
        body = json.dumps({"order_id": "order-test", "paid": True}).encode("utf-8")
        timestamp = str(int(time.time()))
        signature = make_signature("whsec_aiopen_r2_test", timestamp, body)

        resp = await client.post(
            "/api/payments/webhook",
            content=body,
            headers={
                "X-Signature": signature,
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200, f"Expected 200 for valid signature, got {resp.status_code}: {resp.json()}"
        print("✅ Valid webhook signature accepted")

        # 5. Tampered signature -> 401
        bad_sig = make_signature("wrong_secret", timestamp, body)
        resp = await client.post(
            "/api/payments/webhook",
            content=body,
            headers={"X-Signature": bad_sig, "Content-Type": "application/json"},
        )
        assert resp.status_code == 401, f"Expected 401 for bad signature, got {resp.status_code}"
        print("✅ Tampered webhook signature -> 401")

        # 6. Missing signature -> 401
        resp = await client.post(
            "/api/payments/webhook",
            content=body,
            headers={"Content-Type": "application/json"},
        )
        assert resp.status_code == 401, f"Expected 401 for missing signature, got {resp.status_code}"
        print("✅ Missing webhook signature -> 401")

        # 7. Order not found -> 404
        resp = await client.get("/api/orders/nonexistent-order")
        assert resp.status_code == 404, f"Expected 404, got {resp.status_code}"
        print("✅ GET /api/orders/nonexistent -> 404")

        # 8. Timestamp too old -> 401
        old_timestamp = str(int(time.time()) - 400)
        old_sig = make_signature("whsec_aiopen_r2_test", old_timestamp, body)
        resp = await client.post(
            "/api/payments/webhook",
            content=body,
            headers={"X-Signature": old_sig, "Content-Type": "application/json"},
        )
        assert resp.status_code == 401, f"Expected 401 for old timestamp, got {resp.status_code}"
        print("✅ Stale timestamp -> 401")

    print("\n✅ All checkout contract tests PASSED")


if __name__ == "__main__":
    import asyncio

    asyncio.run(run_tests())
