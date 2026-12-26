"""Chaos recovery test for Blinkut inventory service.

Simulates the TTL reaper/consumer dying mid-flow, then verifies that
restarting it recovers stuck PENDING reservations (refunds stock, no
permanently locked inventory).

Requires: local Postgres + Redis running at localhost.
Run: INVENTORY_DATABASE_URL=postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut \
  python3 tests/test_chaos_recovery.py
"""

import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# Set env BEFORE importing service modules (engine created at import time).
os.environ.setdefault(
    "INVENTORY_DATABASE_URL",
    "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut",
)

from sqlalchemy import delete, select, update as sql_update
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession

from services.inventory.app.database import SessionLocal, engine
from services.inventory.app.models import (
    InventoryOnHand,
    Reservation,
    Outbox,
    Base,
)
from services.inventory.app.reaper import reap_once

DATABASE_URL = os.getenv(
    "INVENTORY_DATABASE_URL",
    "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut",
)

STORE_ID = "store-chaos"
PRODUCT_ID = "product-chaos"
STREAM = f"inventory:store:{STORE_ID}:product:{PRODUCT_ID}"


async def setup_db():
    test_engine = create_async_engine(DATABASE_URL)
    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await test_engine.dispose()

    async with SessionLocal() as session:
        async with session.begin():
            await session.execute(delete(Reservation))
            await session.execute(delete(InventoryOnHand))
            await session.execute(delete(Outbox))


async def seed_stock(on_hand: int):
    async with SessionLocal() as session:
        async with session.begin():
            from sqlalchemy.dialects.postgresql import insert as pg_insert
            stmt = (
                pg_insert(InventoryOnHand)
                .values(
                    store_id=STORE_ID,
                    product_id=PRODUCT_ID,
                    on_hand=on_hand,
                    version=0,
                )
                .on_conflict_do_update(
                    constraint="inventory_on_hand_pkey",
                    set_={"on_hand": on_hand, "version": 0},
                )
            )
            await session.execute(stmt)


async def create_expired_reservations(count: int, qty_each: int = 1):
    """Create PENDING reservations with expired TTL (simulating a dead consumer)."""
    past = datetime.now(timezone.utc) - timedelta(seconds=60)
    res_ids = []

    async with SessionLocal() as session:
        async with session.begin():
            for i in range(count):
                await session.execute(
                    sql_update(InventoryOnHand)
                    .where(
                        InventoryOnHand.store_id == STORE_ID,
                        InventoryOnHand.product_id == PRODUCT_ID,
                        InventoryOnHand.on_hand >= qty_each,
                    )
                    .values(
                        on_hand=InventoryOnHand.on_hand - qty_each,
                        version=InventoryOnHand.version + 1,
                    )
                )
                res_id = f"res-chaos-{i}"
                session.add(
                    Reservation(
                        id=res_id,
                        store_id=STORE_ID,
                        product_id=PRODUCT_ID,
                        qty=qty_each,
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
                            "store_id": STORE_ID,
                            "product_id": PRODUCT_ID,
                            "qty": qty_each,
                            "ttl_at": past.isoformat(),
                        },
                        stream=STREAM,
                    )
                )
                res_ids.append(res_id)
            await session.commit()

    return res_ids


async def get_stock() -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            select(InventoryOnHand).where(
                InventoryOnHand.store_id == STORE_ID,
                InventoryOnHand.product_id == PRODUCT_ID,
            )
        )
        row = result.scalar_one()
        return row.on_hand


async def get_reservation_statuses() -> dict[str, int]:
    async with SessionLocal() as session:
        result = await session.execute(
            select(Reservation.status).where(Reservation.store_id == STORE_ID)
        )
        statuses = {}
        for (status,) in result.all():
            statuses[status] = statuses.get(status, 0) + 1
        return statuses


async def main():
    await setup_db()

    stock = 10
    await seed_stock(stock)
    print(f"Seeded stock: {stock}")

    # ── Chaos: consumer/reaper dies mid-flow ──────────────────────────
    res_ids = await create_expired_reservations(5, qty_each=1)
    print(f"Created {len(res_ids)} expired PENDING reservations (consumer 'dead')")

    # Verify they're stuck PENDING and stock is locked.
    statuses = await get_reservation_statuses()
    assert statuses.get("PENDING", 0) == 5, f"Expected 5 PENDING, got {statuses}"
    stock_before = await get_stock()
    assert stock_before == stock - 5, f"Expected stock {stock-5}, got {stock_before}"
    print(f"Chaos confirmed: 5 reservations stuck PENDING, stock locked at {stock_before}")

    # ── Recovery: reaper restarts ─────────────────────────────────────
    async with SessionLocal() as session:
        async with session.begin():
            released = await reap_once(session)
    assert released == 5, f"Expected 5 reaped, got {released}"
    print(f"Reaper recovered {released} expired reservations")

    # Verify all are now RELEASED and stock refunded.
    statuses = await get_reservation_statuses()
    assert statuses.get("RELEASED", 0) == 5, f"Expected 5 RELEASED, got {statuses}"
    assert "PENDING" not in statuses, "No PENDING reservations should remain"
    stock_after = await get_stock()
    assert stock_after == stock, f"Expected stock fully refunded to {stock}, got {stock_after}"
    print(f"Recovery verified: all RELEASED, stock refunded to {stock_after}")

    print("\n✅ Chaos recovery test PASSED — TTL reaper recovers stuck reservations")


if __name__ == "__main__":
    asyncio.run(main())
