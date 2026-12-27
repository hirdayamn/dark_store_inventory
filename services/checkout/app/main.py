"""Checkout service: saga coordinator, idempotency, payment webhook."""

import asyncio
import hmac
import hashlib
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy import select

from services.pkg.logger import configure_logging
from services.pkg.correlation import CorrelationMiddleware
from services.pkg.errors import TooManyRequests
from services.pkg.ratelimit import RateLimiter
from services.pkg.metrics import MetricsMiddleware, metrics_endpoint
from services.checkout.app.database import engine, Base, SessionLocal
from services.checkout.app.models import Order
from services.checkout.app.service import checkout_with_idempotency, handle_payment_webhook, CHECKOUT_AMOUNT_CENTS
from services.checkout.app.webhook_consumer import run_webhook_consumer

logger = configure_logging("checkout")

_stop_event = asyncio.Event()
_bg_tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    _stop_event.clear()
    _bg_tasks.append(asyncio.create_task(run_webhook_consumer(_stop_event)))
    logger.info("Checkout service started")

    yield

    _stop_event.set()
    for task in _bg_tasks:
        task.cancel()
    await asyncio.gather(*_bg_tasks, return_exceptions=True)
    logger.info("Checkout service stopped")


app = FastAPI(title="Blinkut Checkout", version="0.1.0")
app.add_middleware(CorrelationMiddleware)
app.add_middleware(MetricsMiddleware, service_name="checkout")


@app.exception_handler(TooManyRequests)
async def too_many_requests_handler(request: Request, exc: TooManyRequests):
    headers = {}
    if exc.retry_after:
        headers["Retry-After"] = str(exc.retry_after)
    return JSONResponse(status_code=429, content=exc.detail, headers=headers)

PAYMENT_WEBHOOK_SECRET = os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")

# Rate limit on checkout: configurable via env.
CHECKOUT_RATE_LIMIT = int(os.getenv("CHECKOUT_RATE_LIMIT", "30"))
CHECKOUT_WINDOW_SECONDS = int(os.getenv("CHECKOUT_WINDOW_SECONDS", "60"))

_checkout_rate_limiter = RateLimiter()


# ── Schemas ────────────────────────────────────────────────────────────────


class CheckoutRequest(BaseModel):
    reservation_id: str


class CheckoutResponse(BaseModel):
    id: str
    status: str
    reason: Optional[str] = None


class OrderResponse(BaseModel):
    id: str
    status: str


# ── Endpoints ─────────────────────────────────────────────────────────────


@app.get("/health")
async def health():
    return {"status": "ok", "service": "checkout"}


@app.get("/metrics")
async def metrics():
    return metrics_endpoint()


@app.post("/api/checkout")
async def checkout(
    request: Request,
    req: CheckoutRequest,
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
):
    """Checkout saga: reserve → payment intent → wait webhook → confirm/cancel.

    Idempotent via Idempotency-Key header. Replaying the same key returns
    the cached response without side effects. Rate-limited to shed load.
    """
    # ── Rate limit ────────────────────────────────────────────────
    identifier = (
        request.headers.get("X-User-Id")
        or request.headers.get("X-Request-ID")
        or (request.client.host if request.client else "unknown")
    )
    allowed, retry_after = await _checkout_rate_limiter.is_allowed(
        identifier, "/api/checkout", CHECKOUT_RATE_LIMIT, CHECKOUT_WINDOW_SECONDS
    )
    if not allowed:
        raise TooManyRequests(
            "rate limit exceeded",
            retry_after=retry_after,
            details={"endpoint": "/api/checkout"},
        )

    if not idempotency_key:
        raise HTTPException(
            status_code=400,
            detail={"code": "missing_idempotency_key", "message": "Idempotency-Key header is required"},
        )

    status_code, response = await checkout_with_idempotency(
        idempotency_key=idempotency_key,
        reservation_id=req.reservation_id,
        total_cents=CHECKOUT_AMOUNT_CENTS,
    )

    return response


@app.get("/api/orders/{order_id}", response_model=OrderResponse)
async def get_order(order_id: str):
    """Get order status. CONFIRMED once paid."""
    async with SessionLocal() as session:
        result = await session.execute(select(Order).where(Order.id == order_id))
        order = result.scalar_one_or_none()

    if order is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "not_found", "message": "order not found"},
        )

    return OrderResponse(id=order.id, status=order.status)


@app.post("/api/payments/webhook")
async def payment_webhook(
    request: Request,
    x_signature: Optional[str] = Header(None, alias="X-Signature"),
):
    """Receive signed payment webhook from mock provider.

    Signature: X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
    Secret: whsec_aiopen_r2_test
    """
    body = await request.body()

    # ── Verify signature ───────────────────────────────────────────────
    if not x_signature:
        raise HTTPException(status_code=401, detail={"code": "missing_signature"})

    # Parse: t=<timestamp>,v1=<hex>
    parts = {}
    for part in x_signature.split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            parts[k.strip()] = v.strip()

    timestamp = parts.get("t")
    signature = parts.get("v1")

    if not timestamp or not signature:
        raise HTTPException(status_code=401, detail={"code": "malformed_signature"})

    # Reject timestamps older than 5 minutes (replay protection).
    try:
        ts = int(timestamp)
        now = int(datetime.now(timezone.utc).timestamp())
        if abs(now - ts) > 300:
            raise HTTPException(status_code=401, detail={"code": "timestamp_too_old"})
    except ValueError:
        raise HTTPException(status_code=401, detail={"code": "invalid_timestamp"})

    # Compute expected HMAC-SHA256.
    signed_payload = f"{timestamp}.{body.decode('utf-8', errors='replace')}"
    expected = hmac.new(
        PAYMENT_WEBHOOK_SECRET.encode("utf-8"),
        signed_payload.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected, signature):
        raise HTTPException(status_code=401, detail={"code": "invalid_signature"})

    # ── Parse webhook body ─────────────────────────────────────────────
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail={"code": "invalid_json"})

    order_id = payload.get("order_id")
    paid = payload.get("paid", False)
    reason = payload.get("reason")

    if not order_id:
        raise HTTPException(status_code=400, detail={"code": "missing_order_id"})

    # ── Resolve saga ───────────────────────────────────────────────────
    await handle_payment_webhook(order_id, paid=paid, reason=reason)

    return {"status": "received"}
