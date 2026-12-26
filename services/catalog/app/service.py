"""Catalog read model service: upsert stock, cached reads, degraded mode."""

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from services.catalog.app.database import SessionLocal
from services.catalog.app.models import ProductRead
from services.pkg.streams import get_client

logger = logging.getLogger("catalog.service")

CACHE_TTL_SECONDS = int(os.getenv("CATALOG_CACHE_TTL_SECONDS", "30"))
STALE_CACHE_TTL_SECONDS = int(os.getenv("CATALOG_STALE_CACHE_TTL_SECONDS", "300"))


def cache_key(store_id: str) -> str:
    return f"catalog:store:{store_id}:products"


async def upsert_product(
    session: AsyncSession,
    store_id: str,
    product_id: str,
    name: str,
    available_stock: int,
) -> None:
    """Upsert a product_read row. Used by event consumers."""
    stmt = (
        pg_insert(ProductRead)
        .values(
            store_id=store_id,
            product_id=product_id,
            name=name,
            available_stock=available_stock,
            updated_at=datetime.now(timezone.utc),
        )
        .on_conflict_do_update(
            constraint="product_read_pkey",
            set_={
                "name": name,
                "available_stock": available_stock,
                "updated_at": datetime.now(timezone.utc),
            },
        )
    )
    await session.execute(stmt)


async def get_products_from_db(
    session: AsyncSession, store_id: str
) -> List[Dict[str, Any]]:
    """Fetch all products for a store from the read model."""
    result = await session.execute(
        select(ProductRead).where(ProductRead.store_id == store_id)
    )
    rows = result.scalars().all()
    return [
        {
            "store_id": row.store_id,
            "product_id": row.product_id,
            "name": row.name,
            "available_stock": row.available_stock,
            "updated_at": row.updated_at.isoformat(),
        }
        for row in rows
    ]


async def get_products_cached(
    store_id: str,
    db_unavailable: bool = False,
) -> tuple[List[Dict[str, Any]], bool]:
    """Get products from Redis cache or DB. Returns (products, is_stale).

    If the DB is unavailable, serve stale cache with is_stale=True.
    """
    client = get_client()
    key = cache_key(store_id)
    is_stale = False

    # Try cache first.
    cached = await client.get(key)
    if cached:
        try:
            return json.loads(cached), False
        except (json.JSONDecodeError, TypeError):
            pass  # fall through to DB

    # Cache miss: try DB.
    try:
        async with SessionLocal() as session:
            products = await get_products_from_db(session, store_id)
        # Populate cache.
        await client.setex(key, CACHE_TTL_SECONDS, json.dumps(products))
        return products, False
    except Exception:
        logger.exception("DB unavailable for catalog read; serving stale cache")
        # DB failure: serve stale cache if present.
        if cached:
            try:
                products = json.loads(cached)
                # Mark stale and extend TTL so stale data lingers.
                await client.expire(key, STALE_CACHE_TTL_SECONDS)
                return products, True
            except (json.JSONDecodeError, TypeError):
                pass
        # No cache at all and DB is down.
        return [], True


async def invalidate_cache(store_id: str) -> None:
    """Delete the cached product list for a store so next read hits DB."""
    client = get_client()
    await client.delete(cache_key(store_id))
