"""Inventory business logic: reserve, confirm, release with zero oversell."""

import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import select, update, delete
from sqlalchemy.ext.asyncio import AsyncSession

from services.inventory.app.models import (
    InventoryOnHand,
    Reservation,
    Outbox,
    ProcessedEvent,
)
from services.inventory.app.database import SessionLocal
from services.pkg.errors import Conflict, NotFound

DEFAULT_TTL_SECONDS = int(os.getenv("INVENTORY_DEFAULT_TTL_SECONDS", "300"))  # 5 minutes


async def ensure_inventory_row(
    session: AsyncSession, store_id: str, product_id: str
) -> InventoryOnHand:
    """Ensure an inventory_on_hand row exists for the store/product."""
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
            on_hand=0,
            version=0,
        )
        session.add(row)
        await session.flush()
    return row


async def reserve_stock(
    store_id: str,
    product_id: str,
    qty: int,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
) -> str:
    """Atomically reserve stock. Returns reservation_id or raises Conflict if sold out.

    Runs in a single Postgres transaction:
      1. Atomic decrement: UPDATE ... WHERE on_hand >= qty
      2. Insert reservation PENDING
      3. Insert outbox row (InventoryReserved)
    """
    reservation_id = uuid.uuid4().hex
    ttl_at = datetime.now(timezone.utc) + timedelta(seconds=ttl_seconds)

    async with SessionLocal() as session:
        async with session.begin():
            # Lock and decrement stock atomically. If on_hand < qty, zero rows updated
            # → sold out. The RETURNING gives us the new on_hand for the outbox payload.
            result = await session.execute(
                update(InventoryOnHand)
                .where(
                    InventoryOnHand.store_id == store_id,
                    InventoryOnHand.product_id == product_id,
                    InventoryOnHand.on_hand >= qty,
                )
                .values(
                    on_hand=InventoryOnHand.on_hand - qty,
                    version=InventoryOnHand.version + 1,
                    updated_at=datetime.now(timezone.utc),
                )
                .returning(InventoryOnHand.on_hand)
            )
            new_on_hand = result.scalar_one_or_none()
            if new_on_hand is None:
                # Ensure the row exists so we can distinguish "no such product" from sold out.
                await ensure_inventory_row(session, store_id, product_id)
                raise Conflict(
                    "sold out",
                    details={
                        "store_id": store_id,
                        "product_id": product_id,
                        "qty": qty,
                    },
                )

            # Insert reservation PENDING.
            reservation = Reservation(
                id=reservation_id,
                store_id=store_id,
                product_id=product_id,
                qty=qty,
                status="PENDING",
                ttl_at=ttl_at,
                version=0,
            )
            session.add(reservation)

            # Outbox event (same transaction, no dual writes).
            stream = f"inventory:store:{store_id}:product:{product_id}"
            outbox = Outbox(
                aggregate_type="reservation",
                aggregate_id=reservation_id,
                event_type="InventoryReserved",
                payload={
                    "reservation_id": reservation_id,
                    "store_id": store_id,
                    "product_id": product_id,
                    "qty": qty,
                    "ttl_at": ttl_at.isoformat(),
                    "on_hand_after": new_on_hand,
                },
                stream=stream,
            )
            session.add(outbox)

            await session.flush()

    return reservation_id


async def confirm_reservation(reservation_id: str) -> None:
    """Mark a PENDING reservation CONFIRMED. Idempotent: no-op if already CONFIRMED."""
    async with SessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                select(Reservation).where(Reservation.id == reservation_id)
                .with_for_update()
            )
            reservation = result.scalar_one_or_none()
            if reservation is None:
                raise NotFound("reservation not found", details={"reservation_id": reservation_id})
            if reservation.status != "PENDING":
                return  # already confirmed or released — idempotent no-op

            reservation.status = "CONFIRMED"
            reservation.version += 1
            reservation.updated_at = datetime.now(timezone.utc)

            stream = f"inventory:store:{reservation.store_id}:product:{reservation.product_id}"
            session.add(
                Outbox(
                    aggregate_type="reservation",
                    aggregate_id=reservation_id,
                    event_type="InventoryConfirmed",
                    payload={
                        "reservation_id": reservation_id,
                        "store_id": reservation.store_id,
                        "product_id": reservation.product_id,
                        "qty": reservation.qty,
                    },
                    stream=stream,
                )
            )


async def release_reservation(reservation_id: str, reason: str = "released") -> None:
    """Release a PENDING reservation and refund stock. Idempotent."""
    async with SessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                select(Reservation).where(Reservation.id == reservation_id)
                .with_for_update()
            )
            reservation = result.scalar_one_or_none()
            if reservation is None:
                raise NotFound("reservation not found", details={"reservation_id": reservation_id})
            if reservation.status != "PENDING":
                return  # already confirmed or released — idempotent no-op

            reservation.status = "RELEASED"
            reservation.version += 1
            reservation.updated_at = datetime.now(timezone.utc)

            # Refund stock.
            await session.execute(
                update(InventoryOnHand)
                .where(
                    InventoryOnHand.store_id == reservation.store_id,
                    InventoryOnHand.product_id == reservation.product_id,
                )
                .values(
                    on_hand=InventoryOnHand.on_hand + reservation.qty,
                    version=InventoryOnHand.version + 1,
                    updated_at=datetime.now(timezone.utc),
                )
            )

            stream = f"inventory:store:{reservation.store_id}:product:{reservation.product_id}"
            session.add(
                Outbox(
                    aggregate_type="reservation",
                    aggregate_id=reservation_id,
                    event_type="InventoryReleased",
                    payload={
                        "reservation_id": reservation_id,
                        "store_id": reservation.store_id,
                        "product_id": reservation.product_id,
                        "qty": reservation.qty,
                        "reason": reason,
                    },
                    stream=stream,
                )
            )
