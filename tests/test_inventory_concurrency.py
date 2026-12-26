"""Concurrency test for inventory reserve: zero oversell under concurrent hammering.

Calls reserve_stock() concurrently N times against the last K units of one product.
Asserts that exactly K reservations succeed and oversell count = 0.
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services"))

from services.inventory.app.service import reserve_stock, release_reservation
from services.inventory.app.database import SessionLocal
from services.inventory.app.models import InventoryOnHand
from sqlalchemy import select


async def setup_stock(store_id: str, product_id: str, on_hand: int):
    """Seed stock for the test product."""
    async with SessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                select(InventoryOnHand).where(
                    InventoryOnHand.store_id == store_id,
                    InventoryOnHand.product_id == product_id,
                )
            )
            row = result.scalar_one_or_none()
            if row is None:
                row = InventoryOnHand(
                    store_id=store_id,
                    product_id=product_id,
                    on_hand=on_hand,
                    version=0,
                )
                session.add(row)
            else:
                row.on_hand = on_hand
                row.version = 0
            await session.flush()


async def test_zero_oversell():
    store_id = "store-test"
    product_id = "product-hot"
    stock = 10          # last K units
    clients = 200       # N concurrent clients, each wants 1 unit

    await setup_stock(store_id, product_id, stock)

    # Fire N concurrent reserve requests, each for 1 unit.
    tasks = [reserve_stock(store_id, product_id, 1) for _ in range(clients)]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    successes = [r for r in results if not isinstance(r, Exception)]
    failures = [r for r in results if isinstance(r, Exception)]

    # Reload stock to verify no oversell.
    async with SessionLocal() as session:
        result = await session.execute(
            select(InventoryOnHand).where(
                InventoryOnHand.store_id == store_id,
                InventoryOnHand.product_id == product_id,
            )
        )
        row = result.scalar_one()
        remaining = row.on_hand

    print(f"Clients: {clients}, Stock: {stock}")
    print(f"Successful reservations: {len(successes)}")
    print(f"Failures (sold out): {len(failures)}")
    print(f"Remaining on_hand: {remaining}")

    # Zero oversell: exactly `stock` reservations should succeed, remaining = 0.
    assert len(successes) == stock, f"Expected {stock} successes, got {len(successes)}"
    assert remaining == 0, f"Expected remaining=0, got {remaining}"
    assert len(failures) == clients - stock, f"Expected {clients - stock} failures, got {len(failures)}"

    # Release all reservations to restore stock for any subsequent tests.
    for r in successes:
        await release_reservation(r, reason="test_cleanup")

    print("✅ Zero oversell gate PASSED")


if __name__ == "__main__":
    asyncio.run(test_zero_oversell())
