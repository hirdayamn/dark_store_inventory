"""Inventory service: reserve / confirm / release with zero oversell + outbox to Redis Streams."""

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from services.pkg.logger import configure_logging
from services.pkg.correlation import CorrelationMiddleware
from services.pkg.errors import TooManyRequests
from services.pkg.ratelimit import RateLimiter
from services.pkg.waitingroom import WaitingRoom
from services.pkg.metrics import MetricsMiddleware, metrics_endpoint
from services.inventory.app.database import engine, Base, SessionLocal
from services.inventory.app.service import (
    reserve_stock,
    confirm_reservation,
    release_reservation,
)
from services.inventory.app.models import InventoryOnHand, Outbox
from services.inventory.app.relay import run_relay
from services.inventory.app.reaper import run_reaper
from sqlalchemy import select

logger = configure_logging("inventory")

_bg_tasks: list[asyncio.Task] = []
_stop_event = asyncio.Event()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Create tables on startup (dev convenience; migrations manage production schema).
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Start background tasks.
    _stop_event.clear()
    _bg_tasks.append(asyncio.create_task(run_relay(_stop_event)))
    _bg_tasks.append(asyncio.create_task(run_reaper(_stop_event)))
    logger.info("Inventory service started")

    yield

    # Shutdown background tasks.
    _stop_event.set()
    for task in _bg_tasks:
        task.cancel()
    await asyncio.gather(*_bg_tasks, return_exceptions=True)
    logger.info("Inventory service stopped")


app = FastAPI(title="Blinkut Inventory", version="0.1.0")
app.add_middleware(CorrelationMiddleware)
app.add_middleware(MetricsMiddleware, service_name="inventory")


@app.exception_handler(TooManyRequests)
async def too_many_requests_handler(request: Request, exc: TooManyRequests):
    headers = {}
    if exc.retry_after:
        headers["Retry-After"] = str(exc.retry_after)
    return JSONResponse(status_code=429, content=exc.detail, headers=headers)


# ── Configuration ──────────────────────────────────────────────────────────

RESERVE_RATE_LIMIT = int(os.getenv("RESERVE_RATE_LIMIT", "50"))   # requests/min
RESERVE_WINDOW_SECONDS = int(os.getenv("RESERVE_WINDOW_SECONDS", "60"))

WAITING_ROOM_CAPACITY = int(os.getenv("WAITING_ROOM_CAPACITY", "50"))   # active tokens
WAITING_ROOM_TTL_SECONDS = int(os.getenv("WAITING_ROOM_TTL_SECONDS", "300"))

# Flash-sale products that require a waiting-room token.
WAITING_ROOM_PRODUCTS = {
    p.strip()
    for p in os.getenv("WAITING_ROOM_PRODUCTS", "").split(",")
    if p.strip()
}

_rate_limiter = RateLimiter()
_waiting_room = WaitingRoom()


# ── Request/response schemas ──────────────────────────────────────────────


class ReserveRequest(BaseModel):
    store_id: str = Field(..., min_length=1)
    product_id: str = Field(..., min_length=1)
    qty: int = Field(..., ge=1)
    ttl_seconds: Optional[int] = Field(default=300, ge=1)


class ReserveResponse(BaseModel):
    reservation_id: str


class ConfirmRequest(BaseModel):
    reservation_id: str


class ReleaseRequest(BaseModel):
    reservation_id: str
    reason: Optional[str] = "released"


# ── Endpoints ─────────────────────────────────────────────────────────────


@app.get("/health")
async def health():
    return {"status": "ok", "service": "inventory"}


@app.get("/metrics")
async def metrics():
    return metrics_endpoint()


@app.post("/api/cart/reserve", response_model=ReserveResponse)
async def reserve(req: ReserveRequest, request: Request):
    """Atomically reserve stock.

    Rate-limited per user/IP. Flash-sale products additionally require a
    waiting-room token (X-Waiting-Token header; issued on first request).
    Returns reservation_id; 409 when sold out; 429 when load shed.
    """
    # ── Rate limit ────────────────────────────────────────────────
    identifier = (
        request.headers.get("X-User-Id")
        or request.headers.get("X-Request-ID")
        or (request.client.host if request.client else "unknown")
    )
    allowed, retry_after = await _rate_limiter.is_allowed(
        identifier, "/api/cart/reserve", RESERVE_RATE_LIMIT, RESERVE_WINDOW_SECONDS
    )
    if not allowed:
        raise TooManyRequests(
            "rate limit exceeded",
            retry_after=retry_after,
            details={"endpoint": "/api/cart/reserve"},
        )

    # ── Waiting room for flash products ───────────────────────────
    product_key = f"{req.store_id}:{req.product_id}"
    token = request.headers.get("X-Waiting-Token")

    if product_key in WAITING_ROOM_PRODUCTS:
        allowed, new_token, position, retry_after = await _waiting_room.check_or_enter(
            product_key, token, WAITING_ROOM_CAPACITY, WAITING_ROOM_TTL_SECONDS
        )
        if not allowed:
            raise TooManyRequests(
                "waiting room full",
                retry_after=retry_after,
                details={
                    "product": product_key,
                    "position": position,
                    "capacity": WAITING_ROOM_CAPACITY,
                },
            )
    else:
        new_token = token

    try:
        reservation_id = await reserve_stock(
            store_id=req.store_id,
            product_id=req.product_id,
            qty=req.qty,
            ttl_seconds=req.ttl_seconds or 300,
        )
    except HTTPException:
        raise
    except Exception:
        logger.exception("Reserve failed for store=%s product=%s qty=%d", req.store_id, req.product_id, req.qty)
        raise HTTPException(status_code=500, detail="reserve failed")

    body = {"reservation_id": reservation_id}
    headers = {}
    # Attach the waiting-room token so the client can present it on
    # subsequent requests for the same flash product.
    if new_token and product_key in WAITING_ROOM_PRODUCTS:
        headers["X-Waiting-Token"] = new_token
    return JSONResponse(content=body, headers=headers)


@app.post("/api/cart/reserve/{reservation_id}/confirm")
async def confirm(reservation_id: str):
    """Confirm a PENDING reservation. Idempotent."""
    try:
        await confirm_reservation(reservation_id)
        return {"reservation_id": reservation_id, "status": "CONFIRMED"}
    except HTTPException:
        raise
    except Exception:
        logger.exception("Confirm failed for reservation=%s", reservation_id)
        raise HTTPException(status_code=500, detail="confirm failed")


@app.post("/api/cart/reserve/{reservation_id}/release")
async def release(reservation_id: str, req: ReleaseRequest | None = None):
    """Release a PENDING reservation and refund stock. Idempotent."""
    reason = req.reason if req else "released"
    try:
        await release_reservation(reservation_id, reason=reason)
        return {"reservation_id": reservation_id, "status": "RELEASED", "reason": reason}
    except HTTPException:
        raise
    except Exception:
        logger.exception("Release failed for reservation=%s", reservation_id)
        raise HTTPException(status_code=500, detail="release failed")


@app.get("/api/stock/{product_id}")
async def stock_by_product(product_id: str):
    """Nearest-store fulfilment hint: return stores with remaining stock for a product.

    Results ordered by on_hand descending so the client can pick the store with
    the most stock (a proxy for "nearest available" in the absence of geo data).
    Used by checkout when the user's preferred store is sold out (409).
    """
    async with SessionLocal() as session:
        result = await session.execute(
            select(InventoryOnHand.store_id, InventoryOnHand.on_hand)
            .where(
                InventoryOnHand.product_id == product_id,
                InventoryOnHand.on_hand > 0,
            )
            .order_by(InventoryOnHand.on_hand.desc())
        )
        rows = result.all()

    stores = [
        {"store_id": row.store_id, "on_hand": row.on_hand} for row in rows
    ]
    return {"product_id": product_id, "stores": stores}


class SeedStockRequest(BaseModel):
    store_id: str
    product_id: str
    stock: int


@app.post("/api/stock/seed")
async def seed_stock(req: SeedStockRequest):
    """Seed initial stock for a store/product (eval/testing only).

    Sets on_hand directly and emits an InventoryReserved outbox event so the
    catalog read model updates via the event consumer.
    """
    reservation_id = f"seed-{req.store_id}-{req.product_id}"
    stream = f"inventory:store:{req.store_id}:product:{req.product_id}"

    async with SessionLocal() as session:
        async with session.begin():
            # Upsert inventory_on_hand.
            from sqlalchemy.dialects.postgresql import insert as pg_insert
            stmt = (
                pg_insert(InventoryOnHand)
                .values(
                    store_id=req.store_id,
                    product_id=req.product_id,
                    on_hand=req.stock,
                    version=0,
                )
                .on_conflict_do_update(
                    constraint="inventory_on_hand_pkey",
                    set_={"on_hand": req.stock, "version": 0},
                )
            )
            await session.execute(stmt)

            # Emit StockUpdated event so catalog consumer updates product_read.
            session.add(
                Outbox(
                    aggregate_type="reservation",
                    aggregate_id=reservation_id,
                    event_type="StockUpdated",
                    payload={
                        "reservation_id": reservation_id,
                        "store_id": req.store_id,
                        "product_id": req.product_id,
                        "on_hand": req.stock,
                    },
                    stream=stream,
                )
            )

    return {
        "store_id": req.store_id,
        "product_id": req.product_id,
        "on_hand": req.stock,
        "message": "stock seeded",
    }
