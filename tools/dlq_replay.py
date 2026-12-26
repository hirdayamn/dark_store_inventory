"""DLQ + replay tool for Blinkut payment webhook deliveries.

Usage:
  python tools/dlq_replay.py list        # List all DLQ messages
  python tools/dlq_replay.py replay <id> # Replay a specific DLQ delivery
  python tools/dlq_replay.py replay-all  # Replay all DLQ deliveries
"""

import asyncio
import json
import sys
import uuid
from datetime import datetime, timedelta, timezone

sys.path.insert(0, "/Users/hirdayamn/Desktop/AccioJob/round_two/services")

from sqlalchemy import select, update, delete
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession

DATABASE_URL = "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut"


async def list_dlq():
    """List all DLQ (dead-letter queue) webhook deliveries."""
    engine = create_async_engine(DATABASE_URL)
    async with engine.begin() as conn:
        from services.payment.app.models import WebhookDelivery
        result = await conn.execute(
            select(WebhookDelivery).where(WebhookDelivery.status == "DLQ").order_by(WebhookDelivery.created_at)
        )
        rows = result.scalars().all()

    if not rows:
        print("No DLQ messages found.")
        return

    print(f"{'ID':<36} {'Intent ID':<16} {'Order ID':<16} {'Attempts':<9} {'Status':<10} {'Error'}")
    print("-" * 100)
    for row in rows:
        error = (row.error_message or "-")[:60]
        print(
            f"{str(row.id):<36} {row.intent_id:<16} {row.order_id:<16} "
            f"{row.attempt:<9} {row.status:<10} {error}"
        )

    await engine.dispose()


async def replay_delivery(delivery_id_str: str):
    """Replay a specific DLQ delivery by resetting it to PENDING."""
    delivery_id = uuid.UUID(delivery_id_str)
    engine = create_async_engine(DATABASE_URL)
    async with engine.begin() as conn:
        from services.payment.app.models import WebhookDelivery
        result = await conn.execute(
            select(WebhookDelivery).where(WebhookDelivery.id == delivery_id)
        )
        row = result.scalar_one_or_none()
        if row is None:
            print(f"Delivery {delivery_id} not found.")
            await engine.dispose()
            return
        if row.status != "DLQ":
            print(f"Delivery {delivery_id} is not in DLQ (status: {row.status}).")
            await engine.dispose()
            return

        # Reset to PENDING for retry.
        await conn.execute(
            update(WebhookDelivery)
            .where(WebhookDelivery.id == delivery_id)
            .values(status="PENDING", attempt=row.attempt + 1, next_retry_at=datetime.now(timezone.utc), error_message=None)
        )
        await conn.commit()

    print(f"Replayed delivery {delivery_id} (attempt {row.attempt + 1}).")
    await engine.dispose()


async def replay_all():
    """Replay all DLQ deliveries."""
    engine = create_async_engine(DATABASE_URL)
    async with engine.begin() as conn:
        from services.payment.app.models import WebhookDelivery
        result = await conn.execute(
            select(WebhookDelivery).where(WebhookDelivery.status == "DLQ")
        )
        rows = result.scalars().all()

        if not rows:
            print("No DLQ messages to replay.")
            await engine.dispose()
            return

        for row in rows:
            await conn.execute(
                update(WebhookDelivery)
                .where(WebhookDelivery.id == row.id)
                .values(status="PENDING", attempt=row.attempt + 1, next_retry_at=datetime.now(timezone.utc), error_message=None)
            )
        await conn.commit()

    print(f"Replayed {len(rows)} DLQ delivery(ies).")
    await engine.dispose()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)

    command = sys.argv[1]

    if command == "list":
        asyncio.run(list_dlq())
    elif command == "replay" and len(sys.argv) == 3:
        asyncio.run(replay_delivery(sys.argv[2]))
    elif command == "replay-all":
        asyncio.run(replay_all())
    else:
        print(__doc__)
        sys.exit(1)
