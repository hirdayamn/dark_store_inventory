"""Integration tests for inventory service: TTL reaper and outbox relay.

Requires: local Postgres (blinkut db) and Redis running.
"""

import asyncio
import json
import sys
import time

sys.path.insert(0, "services")

from services.inventory.app.database import SessionLocal, engine
from services.inventory.app.models import (
    InventoryOnHand,
    Reservation,
    Outbox,
    Base,
)
from services.inventory.app.service import reserve_stock
from services.inventory.app.reaper import reap_once
from services.inventory.app.relay import relay_once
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
            await session.execute(delete(Reservation))
            await session.execute(delete(InventoryOnHand))
            await session.execute(delete(Outbox))


async def seed_stock(store_id: str, product_id: str, on_hand: int):
    async with SessionLocal() as session:
        async with session.begin():
            from sqlalchemy.dialects.postgresql import insert as pg_insert
            stmt = (
                pg_insert(InventoryOnHand)
                .values(store_id=store_id, product_id=product_id, on_hand=on_hand, version=0)
                .on_conflict_do_update(
                    constraint="inventory_on_hand_pkey",
                    set_={"on_hand": on_hand, "version": 0},
                )
            )
            await session.execute(stmt)


async def test_ttl_reaper():
    """Expired PENDING reservations should be released and stock refunded."""
    store_id = "store-reaper"
    product_id = "product-reaper"

    await seed_stock(store_id, product_id, 10)

    # Reserve 3 units with a very short TTL (already expired)
    from datetime import datetime, timedelta, timezone
    from sqlalchemy import update as sql_update

    past = datetime.now(timezone.utc) - timedelta(seconds=60)  # expired 1 minute ago

    reservation_ids = []
    async with SessionLocal() as session:
        async with session.begin():
            for i in range(3):
                result = await session.execute(
                    sql_update(InventoryOnHand)
                    .where(
                        InventoryOnHand.store_id == store_id,
                        InventoryOnHand.product_id == product_id,
                        InventoryOnHand.on_hand >= 1,
                    )
                    .values(
                        on_hand=InventoryOnHand.on_hand - 1,
                        version=InventoryOnHand.version + 1,
                    )
                    .returning(InventoryOnHand.on_hand)
                )
                new_on_hand = result.scalar_one()
                res_id = f"res-reaper-{i}"
                session.add(
                    Reservation(
                        id=res_id,
                        store_id=store_id,
                        product_id=product_id,
                        qty=1,
                        status="PENDING",
                        ttl_at=past,
                        version=0,
                    )
                )
                session.add(
                    Outbox(
                        aggregate_type="reservation",
                        aggregate_id=res_id,
                        event_type="InventoryReserved",
                        payload={
                            "reservation_id": res_id,
                            "store_id": store_id,
                            "product_id": product_id,
                            "qty": 1,
                            "ttl_at": past.isoformat(),
                            "on_hand_after": new_on_hand,
                        },
                        stream=f"inventory:store:{store_id}:product:{product_id}",
                    )
                )
                reservation_ids.append(res_id)
            await session.commit()

    # Verify reservations exist as PENDING
    async with SessionLocal() as session:
        result = await session.execute(
            select(Reservation).where(Reservation.store_id == store_id)
        )
        pending = result.scalars().all()
        assert len(pending) == 3, f"Expected 3 pending reservations, got {len(pending)}"
        for r in pending:
            assert r.status == "PENDING"

    # Run the reaper
    async with SessionLocal() as session:
        async with session.begin():
            released = await reap_once(session)

    assert released == 3, f"Expected 3 reservations released, got {released}"

    # Verify reservations are RELEASED
    async with SessionLocal() as session:
        result = await session.execute(
            select(Reservation).where(Reservation.store_id == store_id)
        )
        rows = result.scalars().all()
        for r in rows:
            assert r.status == "RELEASED", f"Reservation {r.id} should be RELEASED, got {r.status}"

    # Verify stock refunded (back to 10)
    async with SessionLocal() as session:
        result = await session.execute(
            select(InventoryOnHand).where(
                InventoryOnHand.store_id == store_id,
                InventoryOnHand.product_id == product_id,
            )
        )
        row = result.scalar_one()
        assert row.on_hand == 10, f"Expected on_hand=10, got {row.on_hand}"

    print("✅ TTL reaper: expired reservations released, stock refunded")


async def test_outbox_relay():
    """Unpublished outbox rows should be published to Redis Stream."""
    import redis.asyncio as redis

    store_id = "store-relay"
    product_id = "product-relay"
    stream = f"inventory:store:{store_id}:product:{product_id}"

    redis_client = redis.from_url("redis://localhost:6379/0", decode_responses=True)

    # Clear the stream
    await redis_client.delete(stream)

    # Clear any previously unpublished outbox rows for this stream
    async with SessionLocal() as session:
        async with session.begin():
            await session.execute(delete(Outbox).where(Outbox.stream == stream))

    # Insert an unpublished outbox row
    async with SessionLocal() as session:
        async with session.begin():
            session.add(
                Outbox(
                    aggregate_type="reservation",
                    aggregate_id="res-relay-1",
                    event_type="InventoryReserved",
                    payload={
                        "reservation_id": "res-relay-1",
                        "store_id": store_id,
                        "product_id": product_id,
                        "qty": 5,
                    },
                    stream=stream,
                )
            )
            await session.commit()

    # Run the relay
    async with SessionLocal() as session:
        async with session.begin():
            published = await relay_once(session)

    assert published >= 1, f"Expected at least 1 event published, got {published}"

    # Verify the event is in the Redis Stream
    messages = await redis_client.xread({stream: "0"}, count=10)
    assert len(messages) == 1, f"Expected 1 message in stream, got {len(messages)}"

    # Verify outbox row is marked published
    async with SessionLocal() as session:
        result = await session.execute(select(Outbox).where(Outbox.aggregate_id == "res-relay-1"))
        row = result.scalar_one()
        assert row.published_at is not None, "Outbox row should have published_at set"
        assert row.entry_id is not None, "Outbox row should have entry_id set"

    await redis_client.delete(stream)
    await redis_client.aclose()
    print("✅ Outbox relay: unpublished rows published to Redis Stream")


async def test_reserve_stock_atomic():
    """reserve_stock atomically decrements stock and creates reservation."""
    store_id = "store-atomic"
    product_id = "product-atomic"

    await seed_stock(store_id, product_id, 5)

    # Reserve 3 units
    res_id = await reserve_stock(store_id, product_id, 3)
    assert res_id is not None

    # Verify stock decremented
    async with SessionLocal() as session:
        result = await session.execute(
            select(InventoryOnHand).where(
                InventoryOnHand.store_id == store_id,
                InventoryOnHand.product_id == product_id,
            )
        )
        row = result.scalar_one()
        assert row.on_hand == 2, f"Expected on_hand=2, got {row.on_hand}"

        # Verify reservation exists
        result = await session.execute(
            select(Reservation).where(Reservation.id == res_id)
        )
        res = result.scalar_one()
        assert res.status == "PENDING"
        assert res.qty == 3

    print("✅ reserve_stock: atomic decrement + reservation created")


async def main():
    await setup_db()
    await test_reserve_stock_atomic()
    await test_ttl_reaper()
    await test_outbox_relay()
    print("\n✅ All inventory integration tests PASSED")


if __name__ == "__main__":
    asyncio.run(main())
