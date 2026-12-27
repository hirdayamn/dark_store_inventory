"""Notification worker: consumes order/payment/inventory events from Redis Streams
and logs them (stub for email/Slack/etc.). Also serves the eval setup endpoint."""

import asyncio
import json as _json
import logging
import re
import os
from contextlib import asynccontextmanager
from typing import Dict

import httpx

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from services.pkg.logger import configure_logging
from services.pkg.correlation import CorrelationMiddleware, generate_correlation_id
from services.pkg.metrics import MetricsMiddleware, metrics_endpoint
from services.pkg.streams import get_client, xack, xread_group, ensure_group

logger = configure_logging("notification")

CONSUMER_GROUP = "notification_worker"
CONSUMER_NAME = "notification-worker-1"
POLL_INTERVAL_SECONDS = 1.0
STREAM_SCAN_INTERVAL_SECONDS = 30.0
BATCH_SIZE = 50

STREAM_PATTERNS = ["order:events", "payment:events", "inventory:store:*:product:*"]

# Inventory service URL for seeding stock via eval setup
INVENTORY_SERVICE_URL = os.getenv("INVENTORY_SERVICE_URL", "http://inventory:8000")

_discovered_streams: Dict[str, bool] = {}
_last_scan: float = 0.0

_stop_event = asyncio.Event()
_bg_tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    _stop_event.clear()
    _bg_tasks.append(asyncio.create_task(run_notification_worker(_stop_event)))
    logger.info("Notification service started")
    yield
    _stop_event.set()
    for task in _bg_tasks:
        task.cancel()
    await asyncio.gather(*_bg_tasks, return_exceptions=True)
    logger.info("Notification service stopped")


app = FastAPI(title="Blinkut Notification", version="0.1.0", lifespan=lifespan)
app.add_middleware(CorrelationMiddleware)
app.add_middleware(MetricsMiddleware, service_name="notification")


# ── Eval setup endpoint ───────────────────────────────────────────────────


class EvalSetupRequest(BaseModel):
    store_id: str
    product_id: str
    stock: int
    users: list[dict]


class EvalSetupResponse(BaseModel):
    users: list[dict]


@app.get("/health")
async def health():
    return {"status": "ok", "service": "notification"}


@app.get("/metrics")
async def metrics():
    return metrics_endpoint()


@app.post("/api/eval/setup", response_model=EvalSetupResponse)
async def eval_setup(req: EvalSetupRequest):
    """Seed stock and users for evaluation. Gated behind EVAL_MODE=1.

    Seeds stock via the inventory service, then generates user tokens.
    """
    if os.getenv("EVAL_MODE", "0") != "1":
        raise HTTPException(status_code=404, detail={"code": "not_found"})

    # Seed stock via inventory service so reserve/checkout can find products.
    try:
        async with httpx.AsyncClient() as client:
            await client.post(
                f"{INVENTORY_SERVICE_URL}/api/stock/seed",
                json={
                    "store_id": req.store_id,
                    "product_id": req.product_id,
                    "stock": req.stock,
                },
                timeout=10.0,
            )
    except httpx.RequestError:
        logger.exception("Failed to seed stock via inventory service")
        raise HTTPException(
            status_code=502,
            detail={"code": "inventory_seed_failed", "message": "could not seed stock via inventory service"},
        )

    seeded_users = []
    for user in req.users:
        user_id = user.get("id") or generate_correlation_id()
        token = generate_correlation_id()
        seeded_users.append({"id": user_id, "token": token})

    logger.info(
        "EVAL_SETUP: store_id=%s product_id=%s stock=%d users=%d",
        req.store_id, req.product_id, req.stock, len(seeded_users),
    )

    return EvalSetupResponse(users=seeded_users)


# ── Notification worker ───────────────────────────────────────────────────


async def handle_event(stream: str, entry_id: str, event: dict) -> None:
    """Log a notification for a single event."""
    event_type = event.get("event_type", "unknown")
    payload = event.get("payload", {})
    correlation_id = event.get("correlation_id", generate_correlation_id())

    logger.info(
        "NOTIFICATION: stream=%s event_type=%s order_id=%s reservation_id=%s "
        "correlation_id=%s payload=%s",
        stream,
        event_type,
        payload.get("order_id", "-"),
        payload.get("reservation_id", "-"),
        correlation_id,
        _json_safe(payload),
    )


def _json_safe(obj: object) -> str:
    try:
        return _json.dumps(obj, default=str)
    except Exception:
        return str(obj)


async def discover_streams() -> list[str]:
    """Scan Redis for all relevant streams."""
    client = get_client()
    cursor = 0
    found: list[str] = []
    while True:
        cursor, keys = await client.scan(cursor, match="*", count=100)
        for key in keys:
            if key in ("order:events", "payment:events") or re.match(
                r"^inventory:store:.+:product:.+$", key
            ):
                found.append(key)
        if cursor == 0:
            break
    return found


async def consume_once(streams: Dict[str, bool]) -> None:
    """Read one batch from each stream's consumer group."""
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
                await handle_event(stream, entry_id, event)
                await xack(stream, CONSUMER_GROUP, entry_id)
            except Exception:
                logger.exception("Failed to process notification event %s", entry_id)


async def run_notification_worker(stop_event: asyncio.Event) -> None:
    """Long-running notification worker loop."""
    logger.info("Notification worker started")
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
            logger.exception("Notification worker poll cycle failed")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    logger.info("Notification worker stopped")
