"""Replay tool: rebuild the product_read read model from scratch by reading
all events from the beginning of each inventory stream (entry ID "0")."""

import asyncio
import json
import logging
import re
from typing import Dict, List

from sqlalchemy import select

from services.catalog.app.database import SessionLocal
from services.catalog.app.models import ProcessedEvent, ProductRead
from services.catalog.app.service import upsert_product, invalidate_cache
from services.pkg.streams import get_client

logger = logging.getLogger("catalog.replay")

CONSUMER_GROUP = "catalog_replay"
CONSUMER_NAME = "catalog-replay-1"
STREAM_PATTERN = re.compile(r"^inventory:store:(.+):product:(.+)$")
BATCH_SIZE = 100


async def discover_streams() -> List[str]:
    """Scan Redis for all inventory streams."""
    client = get_client()
    cursor = 0
    found: List[str] = []
    while True:
        cursor, keys = await client.scan(cursor, match="inventory:store:*:product:*", count=100)
        found.extend(keys)
        if cursor == 0:
            break
    return found


async def clear_read_model(session) -> None:
    """Truncate product_read and processed_events for a clean rebuild."""
    await session.execute(ProductRead.__table__.delete())
    await session.execute(ProcessedEvent.__table__.delete())
    await session.commit()


async def replay_stream(stream: str) -> int:
    """Read all events from the beginning of a stream and apply them.

    Returns the number of events applied.
    """
    applied = 0
    last_id = "0"  # start from the very beginning

    while True:
        client = get_client()
        # XREAD (not XREADGROUP) from ID "0" to get all historical events.
        messages = await client.xread({stream: last_id}, count=BATCH_SIZE, block=1000)
        if not messages:
            break

        for _, entries in messages:
            for entry_id, fields in entries:
                last_id = entry_id
                event = {k: v for k, v in fields.items() if k != "id"}

                async with SessionLocal() as session:
                    async with session.begin():
                        # Idempotency check.
                        result = await session.execute(
                            select(ProcessedEvent).where(
                                ProcessedEvent.event_id == event.get("event_id", entry_id),
                                ProcessedEvent.stream == stream,
                            )
                        )
                        if result.scalar_one_or_none():
                            continue

                        await _apply_event(session, stream, entry_id, event)
                        session.add(
                            ProcessedEvent(
                                event_id=event.get("event_id", entry_id),
                                stream=stream,
                                entry_id=entry_id,
                            )
                        )

                applied += 1
                if applied % 1000 == 0:
                    logger.info("Replay progress: %d events applied...", applied)

    return applied


async def _apply_event(session, stream: str, entry_id: str, event: dict) -> None:
    """Apply a single event to the read model."""
    event_type = event.get("event_type", "")
    payload = event.get("payload", {})

    # Parse payload - streams store values as strings; JSON-encoded fields need decoding.
    def decode(v):
        if isinstance(v, str):
            try:
                return json.loads(v)
            except (json.JSONDecodeError, TypeError):
                return v
        return v

    decoded_payload = {k: decode(v) for k, v in payload.items()} if isinstance(payload, dict) else payload

    store_id = decoded_payload.get("store_id")
    product_id = decoded_payload.get("product_id")

    if event_type == "InventoryReserved" and store_id and product_id:
        available_stock = decoded_payload.get("on_hand_after", 0)
        await upsert_product(
            session,
            store_id,
            product_id,
            decoded_payload.get("name", "unknown"),
            int(available_stock),
        )
        await invalidate_cache(store_id)

    elif event_type == "InventoryReleased" and store_id and product_id:
        qty = int(decoded_payload.get("qty", 0))
        await upsert_product(
            session,
            store_id,
            product_id,
            decoded_payload.get("name", "unknown"),
            qty,
        )
        await invalidate_cache(store_id)

    elif event_type == "StockUpdated" and store_id and product_id:
        await upsert_product(
            session,
            store_id,
            product_id,
            decoded_payload.get("name", "unknown"),
            int(decoded_payload.get("on_hand", 0)),
        )
        await invalidate_cache(store_id)


async def run_replay() -> None:
    """Full replay: clear read model, scan all streams, rebuild from entry ID 0."""
    logger.info("Starting full replay of catalog read model")

    async with SessionLocal() as session:
        async with session.begin():
            await clear_read_model(session)

    streams = await discover_streams()
    logger.info("Found %d streams to replay", len(streams))

    total = 0
    for stream in streams:
        count = await replay_stream(stream)
        total += count
        logger.info("Replayed %d events from %s", count, stream)

    logger.info("Replay complete: %d total events applied", total)


if __name__ == "__main__":
    asyncio.run(run_replay())
