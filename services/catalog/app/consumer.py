"""Catalog event consumer: reads Redis Streams and updates the read model."""

import asyncio
import logging
import re
from datetime import datetime, timezone
from typing import Dict, List

from sqlalchemy import select

from services.catalog.app.database import SessionLocal
from services.catalog.app.models import ProcessedEvent
from services.catalog.app.service import upsert_product, invalidate_cache
from services.pkg.streams import get_client, xack, xread_group, ensure_group

logger = logging.getLogger("catalog.consumer")

CONSUMER_GROUP = "catalog_read_model"
CONSUMER_NAME = "catalog-consumer-1"
POLL_INTERVAL_SECONDS = 1.0
STREAM_SCAN_INTERVAL_SECONDS = 30.0
STREAM_PATTERN = re.compile(r"^inventory:store:(.+):product:(.+)$")
BATCH_SIZE = 50

# Streams discovered so far: {stream_name: dummy}
_discovered_streams: Dict[str, bool] = {}
_last_scan: float = 0.0


async def process_event(session, stream: str, entry_id: str, event: dict) -> None:
    """Apply a single event to the read model if not already processed."""
    event_id = event.get("event_id") or entry_id
    event_type = event.get("event_type", "")
    payload = event.get("payload", {})

    # Idempotency: skip if already processed.
    result = await session.execute(
        select(ProcessedEvent).where(
            ProcessedEvent.event_id == event_id,
            ProcessedEvent.stream == stream,
        )
    )
    if result.scalar_one_or_none():
        return

    store_id = payload.get("store_id")
    product_id = payload.get("product_id")

    if event_type == "InventoryReserved" and store_id and product_id:
        available_stock = payload.get("on_hand_after", 0)
        await upsert_product(
            session,
            store_id,
            product_id,
            payload.get("name", "unknown"),
            int(available_stock),
        )
        await invalidate_cache(store_id)

    elif event_type == "InventoryReleased" and store_id and product_id:
        # Release adds stock back; increment available_stock by qty.
        qty = int(payload.get("qty", 0))
        await upsert_product(
            session,
            store_id,
            product_id,
            payload.get("name", "unknown"),
            qty,
        )
        await invalidate_cache(store_id)

    elif event_type == "StockUpdated" and store_id and product_id:
        await upsert_product(
            session,
            store_id,
            product_id,
            payload.get("name", "unknown"),
            int(payload.get("on_hand", 0)),
        )
        await invalidate_cache(store_id)

    # Mark as processed.
    session.add(
        ProcessedEvent(
            event_id=event_id,
            stream=stream,
            entry_id=entry_id,
        )
    )


async def discover_streams() -> List[str]:
    """Scan Redis for inventory streams matching the pattern."""
    client = get_client()
    cursor = 0
    found: List[str] = []
    while True:
        cursor, keys = await client.scan(cursor, match="inventory:store:*:product:*", count=100)
        found.extend(keys)
        if cursor == 0:
            break
    return found


async def ensure_stream_group(stream: str) -> None:
    """Ensure a consumer group exists for a stream."""
    try:
        await ensure_group(stream, CONSUMER_GROUP)
    except Exception:
        logger.exception("Failed to ensure group for stream %s", stream)


async def consume_once(streams: Dict[str, bool]) -> Dict[str, bool]:
    """Read one batch from each stream's consumer group."""
    updated = dict(streams)

    for stream in list(streams.keys()):
        try:
            messages = await xread_group(
                stream=stream,
                group=CONSUMER_GROUP,
                consumer=CONSUMER_NAME,
                count=BATCH_SIZE,
                block_ms=1000,
            )
        except Exception:
            logger.exception("Failed to read from stream %s", stream)
            continue

        for msg in messages:
            entry_id = msg["id"]
            event = {k: v for k, v in msg.items() if k != "id"}

            try:
                async with SessionLocal() as session:
                    async with session.begin():
                        await process_event(session, stream, entry_id, event)
                await xack(stream, CONSUMER_GROUP, entry_id)
            except Exception:
                logger.exception("Failed to process event %s from %s", entry_id, stream)

    return updated


async def run_consumer(stop_event: asyncio.Event) -> None:
    """Long-running consumer loop: discover streams, read, update read model."""
    logger.info("Catalog consumer started")
    global _last_scan
    while not stop_event.is_set():
        try:
            now = datetime.now(timezone.utc).timestamp()

            # Periodically discover new product streams.
            if not _discovered_streams or (now - _last_scan) >= STREAM_SCAN_INTERVAL_SECONDS:
                found = await discover_streams()
                for stream in found:
                    if stream not in _discovered_streams:
                        logger.info("Discovered new stream: %s", stream)
                        await ensure_stream_group(stream)
                        _discovered_streams[stream] = True
                _last_scan = now

            if _discovered_streams:
                await consume_once(_discovered_streams)
        except Exception:
            logger.exception("Consumer poll cycle failed")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    logger.info("Catalog consumer stopped")
