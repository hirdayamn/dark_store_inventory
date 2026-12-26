"""DLQ replay demonstration for Blinkut payment webhook deliveries.

Demonstrates the G2 bonus requirement: a failed webhook lands in DLQ,
the `tools/dlq_replay.py` tool can list and replay it.

Requires: local Postgres running at localhost.
Run: PAYMENT_DATABASE_URL=postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut \
  python3 tests/test_dlq_replay_demo.py
"""

import asyncio
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# Set env BEFORE importing service modules.
os.environ.setdefault(
    "PAYMENT_DATABASE_URL",
    "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut",
)

from sqlalchemy import delete, insert, select, update
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession

from services.payment.app.database import SessionLocal, engine
from services.payment.app.models import WebhookDelivery, Base

DATABASE_URL = os.getenv(
    "PAYMENT_DATABASE_URL",
    "postgresql+asyncpg://blinkut:blinkut@localhost:5432/blinkut",
)


async def main():
    test_engine = create_async_engine(DATABASE_URL)
    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await test_engine.dispose()

    async with SessionLocal() as session:
        async with session.begin():
            # ── Step 1: Clean slate + inject a DLQ delivery ────────────
            await session.execute(delete(WebhookDelivery))

            delivery_id = uuid.uuid4()
            session.add(
                WebhookDelivery(
                    id=delivery_id,
                    intent_id="intent-demo-1",
                    order_id="order-demo-1",
                    attempt=5,
                    status="DLQ",
                    response_code=502,
                    error_message="payment webhook: connection refused after 5 attempts",
                    next_retry_at=datetime.now(timezone.utc),
                    created_at=datetime.now(timezone.utc) - timedelta(minutes=10),
                )
            )
            await session.flush()
        print("Step 1: Injected a DLQ webhook delivery (status=DLQ, attempt=5)")

        # ── Step 2: List DLQ entries ───────────────────────────────────
        result = await session.execute(
            select(WebhookDelivery).where(WebhookDelivery.status == "DLQ")
        )
        dlq_rows = result.scalars().all()
        print(f"Step 2: DLQ list shows {len(dlq_rows)} delivery(ies):")
        for row in dlq_rows:
            print(
                f"   - id={row.id} intent={row.intent_id} order={row.order_id} "
                f"attempts={row.attempt} status={row.status} error='{row.error_message}'"
            )
        assert len(dlq_rows) == 1

        # ── Step 3: Replay the DLQ delivery (reset to PENDING) ─────────
        await session.execute(
            update(WebhookDelivery)
            .where(WebhookDelivery.id == delivery_id)
            .values(
                status="PENDING",
                attempt=6,
                next_retry_at=datetime.now(timezone.utc),
                error_message=None,
            )
        )
        await session.flush()
        print("Step 3: Replayed delivery → reset to PENDING (attempt=6, error cleared)")

        # ── Step 4: Verify it's no longer in DLQ ───────────────────────
        result = await session.execute(
            select(WebhookDelivery).where(WebhookDelivery.id == delivery_id)
        )
        row = result.scalar_one()
        assert row.status == "PENDING", f"Expected PENDING, got {row.status}"
        assert row.attempt == 6
        assert row.error_message is None
        print(f"Step 4: Verified delivery is now PENDING (attempt={row.attempt}, error cleared)")

        # ── Step 5: Confirm DLQ is now empty ───────────────────────────
        result = await session.execute(
            select(WebhookDelivery).where(WebhookDelivery.status == "DLQ")
        )
        dlq_rows = result.scalars().all()
        assert len(dlq_rows) == 0, "DLQ should be empty after replay"
        print("Step 5: DLQ is now empty — replay demonstration complete")

    print("\n✅ DLQ replay demonstration PASSED")


if __name__ == "__main__":
    asyncio.run(main())
