"""Payment mock service: intent creation, delayed signed webhooks, failure injection."""

import asyncio
import hashlib
import hmac
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

import httpx
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from services.payment.app.database import SessionLocal
from services.payment.app.models import PaymentIntent, WebhookDelivery, Outbox

# ── Configuration ──────────────────────────────────────────────────────────

WEBHOOK_SECRET = os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
CHECKOUT_WEBHOOK_URL = os.getenv("CHECKOUT_WEBHOOK_URL", "http://checkout:8000/api/payments/webhook")

# Default delay range (seconds) before sending webhook.
WEBHOOK_DELAY_MIN_SECONDS = int(os.getenv("WEBHOOK_DELAY_MIN_SECONDS", "1"))
WEBHOOK_DELAY_MAX_SECONDS = int(os.getenv("WEBHOOK_DELAY_MAX_SECONDS", "10"))

# Default failure rate (0.0 to 1.0) — mock provider "sometimes failing".
WEBHOOK_FAILURE_RATE = float(os.getenv("WEBHOOK_FAILURE_RATE", "0.10"))

# Max delivery attempts before DLQ.
MAX_WEBHOOK_ATTEMPTS = int(os.getenv("MAX_WEBHOOK_ATTEMPTS", "5"))


def compute_signature(timestamp: str, body: bytes) -> str:
    """Compute HMAC-SHA256 signature per the contract.

    X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
    """
    signed_payload = f"{timestamp}.{body.decode('utf-8', errors='replace')}"
    sig = hmac.new(
        WEBHOOK_SECRET.encode("utf-8"), signed_payload.encode("utf-8"), hashlib.sha256
    ).hexdigest()
    return f"t={timestamp},v1={sig}"


async def create_payment_intent(
    order_id: str,
    reservation_id: str,
    amount_cents: int,
) -> dict:
    """Create a payment intent and schedule a delayed webhook.

    Returns {intent_id, status, webhook_delay_seconds}.
    """
    intent_id = uuid.uuid4().hex
    delay = random.randint(WEBHOOK_DELAY_MIN_SECONDS, WEBHOOK_DELAY_MAX_SECONDS)

    async with SessionLocal() as session:
        async with session.begin():
            intent = PaymentIntent(
                intent_id=intent_id,
                order_id=order_id,
                reservation_id=reservation_id,
                amount_cents=amount_cents,
                status="PENDING",
            )
            session.add(intent)

            # Outbox: PaymentIntentCreated (informational event for notification worker).
            session.add(
                Outbox(
                    aggregate_type="payment",
                    aggregate_id=intent_id,
                    event_type="PaymentIntentCreated",
                    payload={
                        "intent_id": intent_id,
                        "order_id": order_id,
                        "reservation_id": reservation_id,
                        "amount_cents": amount_cents,
                    },
                    stream="payment:events",
                )
            )
            await session.flush()

    # Schedule the delayed webhook delivery as a background task.
    asyncio.create_task(_deliver_webhook_after_delay(intent_id, order_id, amount_cents, delay))

    return {
        "intent_id": intent_id,
        "status": "PENDING",
        "webhook_delay_seconds": delay,
    }


async def _deliver_webhook_after_delay(
    intent_id: str,
    order_id: str,
    amount_cents: int,
    delay_seconds: int,
) -> None:
    """Wait the delay, then attempt webhook delivery with retries."""
    await asyncio.sleep(delay_seconds)

    # Decide success/failure based on configured failure rate.
    will_fail = random.random() < WEBHOOK_FAILURE_RATE

    for attempt in range(1, MAX_WEBHOOK_ATTEMPTS + 1):
        try:
            if will_fail and attempt < MAX_WEBHOOK_ATTEMPTS:
                # Simulate a transient failure.
                await _record_delivery_attempt(
                    intent_id, order_id, attempt, status="FAILED",
                    response_code=None, error_message="simulated transient failure",
                )
                # Exponential backoff before retry.
                backoff = min(2 ** attempt, 30)
                await asyncio.sleep(backoff)
                continue

            # Attempt actual HTTP delivery.
            success, status_code, error = await _send_webhook(
                order_id=order_id,
                paid=not will_fail,
                reason=None if not will_fail else "simulated_payment_failure",
                amount_cents=amount_cents,
            )

            await _record_delivery_attempt(
                intent_id, order_id, attempt, status="DELIVERED" if success else "FAILED",
                response_code=status_code, error_message=error,
            )

            if success:
                # Mark intent as done and publish PaymentReceived/PaymentFailed to streams.
                await _finalize_intent(intent_id, paid=not will_fail)
                return

            # If we get here, delivery failed on the last attempt → DLQ.
            await _record_delivery_attempt(
                intent_id, order_id, attempt, status="DLQ",
                response_code=status_code, error_message=error or "max retries exceeded",
            )
            await _finalize_intent(intent_id, paid=False, reason="webhook_delivery_failed")
            return

        except Exception:
            await _record_delivery_attempt(
                intent_id, order_id, attempt, status="FAILED",
                response_code=None, error_message="unexpected delivery error",
            )
            if attempt < MAX_WEBHOOK_ATTEMPTS:
                backoff = min(2 ** attempt, 30)
                await asyncio.sleep(backoff)

    # Exhausted all attempts → DLQ.
    await _record_delivery_attempt(
        intent_id, order_id, MAX_WEBHOOK_ATTEMPTS, status="DLQ",
        response_code=None, error_message="max retries exhausted",
    )
    await _finalize_intent(intent_id, paid=False, reason="webhook_delivery_failed")


async def _send_webhook(
    order_id: str,
    paid: bool,
    reason: Optional[str],
    amount_cents: int,
) -> tuple[bool, Optional[int], Optional[str]]:
    """Send HTTP webhook to checkout service with HMAC-SHA256 signature.

    Returns (success, status_code, error_message).
    """
    payload = {
        "order_id": order_id,
        "paid": paid,
        "amount_cents": amount_cents,
    }
    if reason:
        payload["reason"] = reason

    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    timestamp = str(int(__import__("datetime").datetime.now(__import__("datetime").timezone.utc).timestamp()))
    signature = compute_signature(timestamp, body)

    headers = {
        "X-Signature": signature,
        "Content-Type": "application/json",
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(CHECKOUT_WEBHOOK_URL, content=body, headers=headers)
            if 200 <= resp.status_code < 300:
                return True, resp.status_code, None
            return False, resp.status_code, resp.text
    except httpx.RequestError as e:
        return False, None, str(e)


async def _record_delivery_attempt(
    intent_id: str,
    order_id: str,
    attempt: int,
    status: str,
    response_code: Optional[int],
    error_message: Optional[str],
) -> None:
    """Record a webhook delivery attempt."""
    async with SessionLocal() as session:
        async with session.begin():
            delivery = WebhookDelivery(
                intent_id=intent_id,
                order_id=order_id,
                attempt=attempt,
                status=status,
                response_code=response_code,
                error_message=error_message,
                next_retry_at=(
                    datetime.now(timezone.utc) + timedelta(seconds=30)
                    if status == "FAILED"
                    else None
                ),
            )
            session.add(delivery)


async def _finalize_intent(
    intent_id: str,
    paid: bool,
    reason: Optional[str] = None,
) -> None:
    """Mark intent as complete and publish PaymentReceived/PaymentFailed to streams."""
    async with SessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                select(PaymentIntent).where(PaymentIntent.intent_id == intent_id)
            )
            intent = result.scalar_one_or_none()
            if intent is None:
                return
            intent.status = "SENT" if paid else "FAILED"
            intent.webhook_sent_at = datetime.now(timezone.utc)

            event_type = "PaymentReceived" if paid else "PaymentFailed"
            session.add(
                Outbox(
                    aggregate_type="payment",
                    aggregate_id=intent_id,
                    event_type=event_type,
                    payload={
                        "intent_id": intent_id,
                        "order_id": intent.order_id,
                        "amount_cents": intent.amount_cents,
                        "ts": datetime.now(timezone.utc).isoformat(),
                        "reason": reason,
                    },
                    stream="payment:events",
                )
            )
