"""Outbox relay: polls unpublished outbox rows and publishes to Redis Streams."""

import asyncio
import logging
import os
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from services.inventory.app.database import SessionLocal, engine
from services.inventory.app.models import Outbox
from services.pkg.streams import xadd, get_client

logger = logging.getLogger("inventory.relay")

POLL_INTERVAL_SECONDS = float(os.getenv("INVENTORY_RELAY_POLL_SECONDS", "1.0"))
BATCH_SIZE = int(os.getenv("INVENTORY_RELAY_BATCH_SIZE", "50"))


async def relay_once(session: AsyncSession) -> int:
    """Publish one batch of unpublished outbox rows to Redis Streams. Returns count published."""
    result = await session.execute(
        select(Outbox)
        .where(Outbox.published_at.is_(None))
        .order_by(Outbox.created_at)
        .limit(BATCH_SIZE)
        .with_for_update(skip_locked=True)
    )
    rows = result.scalars().all()
    if not rows:
        return 0

    client = get_client()
    published_now = datetime.now(timezone.utc)

    for row in rows:
        try:
            entry_id = await xadd(
                stream=row.stream,
                fields={
                    "event_id": str(row.id),
                    "event_type": row.event_type,
                    "aggregate_type": row.aggregate_type,
                    "aggregate_id": row.aggregate_id,
                    "payload": row.payload,
                    "created_at": row.created_at.isoformat(),
                },
            )
            row.published_at = published_now
            row.entry_id = entry_id
        except Exception:
            logger.exception("Failed to publish outbox id=%s to stream=%s", row.id, row.stream)
            # Leave published_at NULL so it is retried on the next poll.

    await session.commit()
    return len(rows)


async def run_relay(stop_event: asyncio.Event) -> None:
    """Long-running relay loop. Publishes outbox rows to Redis Streams until stop_event is set."""
    logger.info("Outbox relay started")
    while not stop_event.is_set():
        try:
            async with SessionLocal() as session:
                async with session.begin():
                    await relay_once(session)
        except Exception:
            logger.exception("Relay poll cycle failed")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    logger.info("Outbox relay stopped")
