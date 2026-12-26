"""Catalog & read service: CQRS read model with Redis cache and degraded mode."""

import asyncio
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from services.pkg.logger import configure_logging
from services.pkg.correlation import CorrelationMiddleware
from services.pkg.metrics import MetricsMiddleware, metrics_endpoint
from services.catalog.app.database import engine, Base, SessionLocal
from services.catalog.app.models import ProductRead
from services.catalog.app.service import get_products_cached
from services.catalog.app.consumer import run_consumer
from sqlalchemy import select

logger = configure_logging("catalog")

_stop_event = asyncio.Event()
_bg_tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Create tables on startup.
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Start the event consumer background task.
    _stop_event.clear()
    _bg_tasks.append(asyncio.create_task(run_consumer(_stop_event)))
    logger.info("Catalog service started")

    yield

    _stop_event.set()
    for task in _bg_tasks:
        task.cancel()
    await asyncio.gather(*_bg_tasks, return_exceptions=True)
    logger.info("Catalog service stopped")


app = FastAPI(title="Blinkut Catalog", version="0.1.0", lifespan=lifespan)
app.add_middleware(CorrelationMiddleware)
app.add_middleware(MetricsMiddleware, service_name="catalog")


class Product(BaseModel):
    store_id: str
    product_id: str
    name: str
    available_stock: int
    updated_at: Optional[str] = None


@app.get("/health")
async def health():
    return {"status": "ok", "service": "catalog"}


@app.get("/metrics")
async def metrics():
    return metrics_endpoint()


@app.get("/api/stores/{store_id}/products")
async def list_products(store_id: str):
    """List products + available stock for a store.

    Served from Redis cache with short TTL; falls back to the read model (Postgres).
    If the DB is unavailable, serves stale cache with X-Stale: true header.
    """
    products, is_stale = await get_products_cached(store_id)

    body = {
        "store_id": store_id,
        "products": products,
    }
    headers = {}
    if is_stale:
        body["stale"] = True
        headers["X-Stale"] = "true"

    return JSONResponse(content=body, headers=headers)


@app.post("/api/admin/replay")
async def trigger_replay():
    """Admin endpoint: rebuild the read model from all stream events (entry ID 0)."""
    from services.catalog.app.replay import run_replay

    await run_replay()
    return {"status": "replay_complete"}


@app.get("/api/admin/restock-suggestions")
async def restock_suggestions(store_id: str | None = None, low_stock_threshold: int = 10):
    """Restock suggestions based on current stock levels.

    Returns products with available_stock below the threshold, with a suggested
    restock quantity (3x current stock, minimum 50) based on sales velocity
    proxy (current stock depletion rate).
    """
    async with SessionLocal() as session:
        stmt = select(ProductRead).where(ProductRead.available_stock < low_stock_threshold)
        if store_id:
            stmt = stmt.where(ProductRead.store_id == store_id)
        stmt = stmt.order_by(ProductRead.available_stock.asc())
        result = await session.execute(stmt)
        rows = result.scalars().all()

    suggestions = []
    for row in rows:
        current = row.available_stock
        suggested_qty = max(50, current * 3)
        suggestions.append({
            "store_id": row.store_id,
            "product_id": row.product_id,
            "name": row.name,
            "available_stock": current,
            "suggested_restock_qty": suggested_qty,
        })

    return {"store_id": store_id, "low_stock_threshold": low_stock_threshold, "suggestions": suggestions}
