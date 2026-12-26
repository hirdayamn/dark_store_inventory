"""Checkout webhook consumer: reads PaymentReceived/PaymentFailed from Redis Streams
and resolves the corresponding saga."""

import asyncio
import logging
import re
from typing import Dict

from sqlalchemy import select

from services.checkout.app.database import SessionLocal
from services.checkout.app.models import ProcessedEvent
from services.checkout.app.service import handle_payment_webhook
from services.pkg.streams import get_client, xack, xread_group, ensure_group

logger = logging.getLogger("checkout.webhook_consumer")

CONSUMER_GROUP = "checkout_webhook"
CONSUMER_NAME = "checkout-webhook-1"
POLL_INTERVAL_SECONDS = 1.0
STREAM_SCAN_INTERVAL_SECONDS = 30.0
BATCH_SIZE = 50

_discovered_streams: Dict[str, bool] = {}
_last_scan: float = 0.0


async def process_webhook_event(stream: str, entry_id: str, event: dict) -> None:
    """Apply a payment webhook event to the corresponding order saga."""
    event_type = event.get("event_type", "")
    payload = event.get("payload", {})
    order_id = payload.get("order_id")

    if not order_id:
        logger.warning("Webhook event without order_id: %s", event_type)
        return

    # Idempotency: skip if already processed.
    async with SessionLocal() as session:
        result = await session.execute(
            select(ProcessedEvent).where(
                ProcessedEvent.event_id == event.get("event_id", entry_id),
                ProcessedEvent.stream == stream,
            )
        )
        if result.scalar_one_or_none():
            return

        session.add(
            ProcessedEvent(
                event_id=event.get("event_id", entry_id),
                stream=stream,
                entry_id=entry_id,
            )
        )
        await session.commit()

    if event_type == "PaymentReceived":
        await handle_payment_webhook(order_id, paid=True)
        logger.info("Order %s confirmed via PaymentReceived", order_id)
    elif event_type == "PaymentFailed":
        await handle_payment_webhook(order_id, paid=False, reason=payload.get("reason"))
        logger.info("Order %s cancelled via PaymentFailed", order_id)
    else:
        logger.warning("Unknown webhook event type: %s", event_type)


async def discover_streams() -> list[str]:
    """Scan Redis for payment event streams."""
    client = get_client()
    cursor = 0
    found: list[str] = []
    while True:
        cursor, keys = await client.scan(cursor, match="payment:events", count=100)
        found.extend(keys)
        if cursor == 0:
            break
    return found


async def consume_once(streams: Dict[str, bool]) -> None:
    """Read one batch from the payment events stream."""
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
                await process_webhook_event(stream, entry_id, event)
                await xack(stream, CONSUMER_GROUP, entry_id)
            except Exception:
                logger.exception("Failed to process webhook event %s", entry_id)


async def run_webhook_consumer(stop_event: asyncio.Event) -> None:
    """Long-running consumer loop for payment webhook events."""
    logger.info("Checkout webhook consumer started")
    global _last_scan
    import time

    while not stop_event.is_set():
        try:
            now = time.time()
            if not _discovered_streams or (now - _last_scan) >= STREAM_SCAN_INTERVAL_SECONDS:
                found = await discover_streams()
                for stream in found:
                    if stream not in _discovered_streams:
                        logger.info("Discovered stream: %s", stream)
                        await ensure_group(stream, CONSUMER_GROUP)
                        _discovered_streams[stream] = True
                _last_scan = now

            if _discovered_streams:
                await consume_once(_discovered_streams)
        except Exception:
            logger.exception("Webhook consumer poll cycle failed")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    logger.info("Checkout webhook consumer stopped")
