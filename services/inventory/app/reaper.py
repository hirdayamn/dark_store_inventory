"""TTL reaper: releases expired PENDING reservations and refunds stock."""

import asyncio
import logging
import os
from datetime import datetime, timezone

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from services.inventory.app.database import SessionLocal
from services.inventory.app.models import Reservation, Outbox, InventoryOnHand

logger = logging.getLogger("inventory.reaper")

POLL_INTERVAL_SECONDS = float(os.getenv("INVENTORY_REAPER_POLL_SECONDS", "2.0"))
BATCH_SIZE = int(os.getenv("INVENTORY_REAPER_BATCH_SIZE", "100"))


async def reap_once(session: AsyncSession) -> int:
    """Release one batch of expired PENDING reservations. Returns count released.

    All work happens in a single transaction/session to avoid lock escalation
    between the reaper's SELECT ... FOR UPDATE and the release UPDATE.
    """
    now = datetime.now(timezone.utc)

    result = await session.execute(
        select(Reservation.id, Reservation.store_id, Reservation.product_id, Reservation.qty)
        .where(
            Reservation.status == "PENDING",
            Reservation.ttl_at < now,
        )
        .order_by(Reservation.ttl_at)
        .limit(BATCH_SIZE)
        .with_for_update(skip_locked=True)
    )
    rows = result.all()
    if not rows:
        return 0

    released = 0
    for rid, store_id, product_id, qty in rows:
        # Mark reservation RELEASED.
        await session.execute(
            update(Reservation)
            .where(Reservation.id == rid)
            .values(
                status="RELEASED",
                version=Reservation.version + 1,
                updated_at=datetime.now(timezone.utc),
            )
        )

        # Refund stock.
        await session.execute(
            update(InventoryOnHand)
            .where(
                InventoryOnHand.store_id == store_id,
                InventoryOnHand.product_id == product_id,
            )
            .values(
                on_hand=InventoryOnHand.on_hand + qty,
                version=InventoryOnHand.version + 1,
                updated_at=datetime.now(timezone.utc),
            )
        )

        # Outbox event.
        stream = f"inventory:store:{store_id}:product:{product_id}"
        session.add(
            Outbox(
                aggregate_type="reservation",
                aggregate_id=rid,
                event_type="InventoryReleased",
                payload={
                    "reservation_id": rid,
                    "store_id": store_id,
                    "product_id": product_id,
                    "qty": qty,
                    "reason": "ttl_expired",
                },
                stream=stream,
            )
        )
        released += 1

    await session.commit()
    return released


async def run_reaper(stop_event: asyncio.Event) -> None:
    """Long-running reaper loop. Releases expired reservations until stop_event is set."""
    logger.info("TTL reaper started")
    while not stop_event.is_set():
        try:
            async with SessionLocal() as session:
                async with session.begin():
                    count = await reap_once(session)
                    if count:
                        logger.info("Reaper released %d expired reservations", count)
        except Exception:
            logger.exception("Reaper poll cycle failed")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    logger.info("TTL reaper stopped")
