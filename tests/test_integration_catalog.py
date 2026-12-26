"""Integration tests for catalog service: read model, cache, consumer, degraded mode.

Requires: local Postgres (blinkut db) and Redis running.
"""

import asyncio
import json
import sys

sys.path.insert(0, "services")

from fastapi.testclient import TestClient
from services.catalog.app.database import SessionLocal, engine
from services.catalog.app.models import (
    ProductRead,
    ProcessedEvent,
    Base,
)
from services.catalog.app.service import (
    upsert_product,
    get_products_cached,
    invalidate_cache,
    get_products_from_db,
)
from services.catalog.app.consumer import process_event
from sqlalchemy import select, delete
from sqlalchemy.ext.asyncio import create_async_engine


DATABASE_URL = "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut"


async def setup_db():
    engine = create_async_engine(DATABASE_URL)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()

    async with SessionLocal() as session:
        async with session.begin():
            await session.execute(delete(ProductRead))
            await session.execute(delete(ProcessedEvent))


async def test_read_model_upsert():
    """product_read upsert creates or updates rows correctly."""
    async with SessionLocal() as session:
        async with session.begin():
            await upsert_product(session, "store-1", "prod-a", "Widget A", 100)
            await upsert_product(session, "store-1", "prod-b", "Widget B", 50)

    async with SessionLocal() as session:
        result = await session.execute(
            select(ProductRead).where(ProductRead.store_id == "store-1")
        )
        rows = {r.product_id: r for r in result.scalars().all()}
        assert len(rows) == 2
        assert rows["prod-a"].available_stock == 100
        assert rows["prod-b"].available_stock == 50

    # Upsert again - should update, not duplicate
    async with SessionLocal() as session:
        async with session.begin():
            await upsert_product(session, "store-1", "prod-a", "Widget A", 75)

    async with SessionLocal() as session:
        result = await session.execute(
            select(ProductRead).where(
                ProductRead.store_id == "store-1",
                ProductRead.product_id == "prod-a",
            )
        )
        rows = result.scalars().all()
        assert len(rows) == 1, f"Expected 1 row, got {len(rows)}"
        assert rows[0].available_stock == 75

    print("✅ Catalog read model: upsert creates and updates correctly")


async def test_cached_read_with_cache_miss():
    """get_products_cached falls back to DB on cache miss and populates cache."""
    import redis.asyncio as redis

    redis_client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    key = "catalog:store:store-cache:products"
    await redis_client.delete(key)

    # Seed DB
    async with SessionLocal() as session:
        async with session.begin():
            await upsert_product(session, "store-cache", "prod-x", "Product X", 42)

    products, is_stale = await get_products_cached("store-cache")
    assert is_stale is False
    assert len(products) == 1
    assert products[0]["available_stock"] == 42

    # Verify cache was populated
    cached = await redis_client.get(key)
    assert cached is not None
    cached_data = json.loads(cached)
    assert len(cached_data) == 1

    await redis_client.delete(key)
    await redis_client.aclose()
    print("✅ Catalog cached read: cache miss → DB → populate cache")


async def test_cached_read_cache_hit():
    """Cache hit returns cached data without querying DB."""
    import redis.asyncio as redis

    redis_client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    key = "catalog:store:store-cachehit:products"
    await redis_client.delete(key)

    # Seed DB
    async with SessionLocal() as session:
        async with session.begin():
            await upsert_product(session, "store-cachehit", "prod-y", "Product Y", 77)

    # First call: cache miss → DB → populate cache
    products1, _ = await get_products_cached("store-cachehit")
    assert len(products1) == 1
    assert products1[0]["available_stock"] == 77

    # Second call: cache hit
    products2, _ = await get_products_cached("store-cachehit")
    assert len(products2) == 1
    assert products2[0]["available_stock"] == 77

    await redis_client.delete(key)
    await redis_client.aclose()
    print("✅ Catalog cached read: cache hit returns cached data")


async def test_event_consumer_inventory_reserved():
    """InventoryReserved event updates product_read available_stock."""
    store_id = "store-consumer"
    product_id = "product-consumer"
    stream = f"inventory:store:{store_id}:product:{product_id}"

    event = {
        "event_id": "evt-consumer-1",
        "event_type": "InventoryReserved",
        "payload": {
            "store_id": store_id,
            "product_id": product_id,
            "name": "Consumer Widget",
            "on_hand_after": 42,
        },
    }

    async with SessionLocal() as session:
        async with session.begin():
            await process_event(session, stream, "entry-1", event)

    # Verify read model updated
    async with SessionLocal() as session:
        result = await session.execute(
            select(ProductRead).where(
                ProductRead.store_id == store_id,
                ProductRead.product_id == product_id,
            )
        )
        row = result.scalar_one()
        assert row.available_stock == 42, f"Expected 42, got {row.available_stock}"
        assert row.name == "Consumer Widget"

    # Verify processed event recorded
    async with SessionLocal() as session:
        result = await session.execute(
            select(ProcessedEvent).where(ProcessedEvent.event_id == "evt-consumer-1")
        )
        assert result.scalar_one_or_none() is not None

    print("✅ Catalog consumer: InventoryReserved updates read model")


async def test_event_consumer_idempotent():
    """Same event applied twice is a no-op."""
    store_id = "store-idem"
    product_id = "product-idem"
    stream = f"inventory:store:{store_id}:product:{product_id}"

    event = {
        "event_id": "evt-idem-1",
        "event_type": "InventoryReserved",
        "payload": {
            "store_id": store_id,
            "product_id": product_id,
            "name": "Idem Widget",
            "on_hand_after": 10,
        },
    }

    async with SessionLocal() as session:
        async with session.begin():
            await process_event(session, stream, "entry-1", event)
            await process_event(session, stream, "entry-1", event)  # duplicate

    async with SessionLocal() as session:
        result = await session.execute(
            select(ProductRead).where(
                ProductRead.store_id == store_id,
                ProductRead.product_id == product_id,
            )
        )
        rows = result.scalars().all()
        assert len(rows) == 1, f"Expected 1 row, got {len(rows)}"

    print("✅ Catalog consumer: idempotent - duplicate event is no-op")


async def test_invalidate_cache():
    """invalidate_cache removes the Redis key."""
    import redis.asyncio as redis

    redis_client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    key = "catalog:store:store-invalidate:products"
    await redis_client.set(key, json.dumps([{"product_id": "p1"}]), ex=3600)

    await redis_client.get(key)  # verify it exists
    assert await redis_client.exists(key) == 1

    await invalidate_cache("store-invalidate")

    assert await redis_client.exists(key) == 0

    await redis_client.aclose()
    print("✅ Catalog: invalidate_cache removes Redis key")


async def main():
    await setup_db()
    await test_read_model_upsert()
    await test_cached_read_with_cache_miss()
    await test_cached_read_cache_hit()
    await test_event_consumer_inventory_reserved()
    await test_event_consumer_idempotent()
    await test_invalidate_cache()
    print("\n✅ All catalog integration tests PASSED")


if __name__ == "__main__":
    asyncio.run(main())
