"""Checkout saga service: reserve → payment → confirm/cancel with idempotency."""

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

import httpx
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from services.checkout.app.database import SessionLocal
from services.checkout.app.models import Order, IdempotencyKey, Outbox, ProcessedEvent
from services.pkg.circuitbreaker import CircuitBreaker
from services.pkg.errors import Conflict, NotFound, TooManyRequests

# ── Configuration ──────────────────────────────────────────────────────────

PAYMENT_SERVICE_URL = os.getenv("PAYMENT_SERVICE_URL", "http://payment:8000")
INVENTORY_SERVICE_URL = os.getenv("INVENTORY_SERVICE_URL", "http://inventory:8000")
PAYMENT_TIMEOUT_SECONDS = int(os.getenv("CHECKOUT_PAYMENT_TIMEOUT_SECONDS", "30"))
IDEMPOTENCY_TTL_SECONDS = int(os.getenv("CHECKOUT_IDEMPOTENCY_TTL_SECONDS", "86400"))
CHECKOUT_AMOUNT_CENTS = int(os.getenv("CHECKOUT_AMOUNT_CENTS", "1000"))

# ── Circuit breakers for downstream services ──────────────────────────────

# Protects checkout from a slow/down inventory service: fail fast instead
# of exhausting the 30s payment timeout on every request.
_inventory_cb = CircuitBreaker(
    name="inventory",
    failure_threshold=int(os.getenv("CB_INVENTORY_FAILURE_THRESHOLD", "5")),
    recovery_timeout=float(os.getenv("CB_INVENTORY_RECOVERY_TIMEOUT", "30.0")),
)

# Protects checkout from a slow/down payment mock.
_payment_cb = CircuitBreaker(
    name="payment",
    failure_threshold=int(os.getenv("CB_PAYMENT_FAILURE_THRESHOLD", "5")),
    recovery_timeout=float(os.getenv("CB_PAYMENT_RECOVERY_TIMEOUT", "30.0")),
)

# ── In-flight saga state ───────────────────────────────────────────────────

# Maps order_id → asyncio.Event that the checkout endpoint awaits on
# while waiting for the payment webhook.
#
# LIMITATION: This is in-memory and only works for a single service instance.
# For multi-instance deployment, replace with Redis-based pub/sub (e.g.,
# Redis pub/sub channels or a Redis stream per order_id) so that the webhook
# handler on one instance can signal the checkout endpoint on another.
_saga_events: Dict[str, asyncio.Event] = {}
_saga_events_lock = asyncio.Lock()


async def _get_saga_event(order_id: str) -> asyncio.Event:
    async with _saga_events_lock:
        if order_id not in _saga_events:
            _saga_events[order_id] = asyncio.Event()
        return _saga_events[order_id]


async def _set_saga_event(order_id: str) -> None:
    async with _saga_events_lock:
        event = _saga_events.get(order_id)
        if event:
            event.set()


# ── Idempotency ────────────────────────────────────────────────────────────

async def check_idempotency(key: str) -> Optional[Tuple[int, dict]]:
    """Return (status_code, response) if key exists and not expired, else None."""
    async with SessionLocal() as session:
        result = await session.execute(
            select(IdempotencyKey).where(
                IdempotencyKey.key == key,
                IdempotencyKey.expires_at > datetime.now(timezone.utc),
            )
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return row.status_code, row.response


async def save_idempotency(
    key: str,
    order_id: Optional[str],
    status_code: int,
    response: dict,
) -> None:
    """Cache the response for an idempotency key."""
    async with SessionLocal() as session:
        async with session.begin():
            session.add(
                IdempotencyKey(
                    key=key,
                    order_id=order_id,
                    status_code=status_code,
                    response=response,
                    expires_at=datetime.now(timezone.utc)
                    + timedelta(seconds=IDEMPOTENCY_TTL_SECONDS),
                )
            )


# ── Saga steps ─────────────────────────────────────────────────────────────

async def _confirm_reservation(reservation_id: str) -> bool:
    """Tell inventory to confirm the reservation. Returns True on success.

    Circuit breaker trips if inventory is repeatedly unreachable, causing
    checkout to fail fast (CircuitOpenError → False) instead of hanging.
    """
    async def _call():
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"{INVENTORY_SERVICE_URL}/api/cart/reserve/{reservation_id}/confirm",
                timeout=5.0,
            )
            return resp.status_code == 200

    try:
        return await _inventory_cb.call(_call)
    except CircuitOpenError:
        return False
    except httpx.RequestError:
        return False


async def _release_reservation(reservation_id: str, reason: str) -> bool:
    """Tell inventory to release the reservation.

    Circuit breaker trips if inventory is repeatedly unreachable.
    """
    async def _call():
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"{INVENTORY_SERVICE_URL}/api/cart/reserve/{reservation_id}/release",
                json={"reason": reason},
                timeout=5.0,
            )
            return resp.status_code == 200

    try:
        return await _inventory_cb.call(_call)
    except CircuitOpenError:
        return False
    except httpx.RequestError:
        return False


async def _create_payment_intent(
    order_id: str, reservation_id: str, total_cents: int
) -> Optional[str]:
    """Ask the payment mock to create a payment intent. Returns intent_id or None.

    Circuit breaker trips if payment mock is repeatedly unreachable.
    """
    async def _call():
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"{PAYMENT_SERVICE_URL}/api/payments/intent",
                json={
                    "order_id": order_id,
                    "reservation_id": reservation_id,
                    "amount_cents": total_cents,
                },
                timeout=5.0,
            )
            if resp.status_code == 200:
                return resp.json().get("intent_id")
            return None

    try:
        return await _payment_cb.call(_call)
    except CircuitOpenError:
        return None
    except httpx.RequestError:
        return None


# ── Public saga API ────────────────────────────────────────────────────────

async def checkout_with_idempotency(
    idempotency_key: str,
    reservation_id: str,
    total_cents: int,
) -> Tuple[int, dict]:
    """Run the checkout saga with idempotency.

    Returns (status_code, response_body).
    """
    # 1. Check idempotency — short-circuit replay.
    cached = await check_idempotency(idempotency_key)
    if cached is not None:
        return cached

    # 2. Create order PENDING.
    order_id = uuid.uuid4().hex
    async with SessionLocal() as session:
        async with session.begin():
            order = Order(
                id=order_id,
                reservation_id=reservation_id,
                status="PENDING",
                total_cents=total_cents,
                version=0,
            )
            session.add(order)

            # Outbox: OrderCreated.
            session.add(
                Outbox(
                    aggregate_type="order",
                    aggregate_id=order_id,
                    event_type="OrderCreated",
                    payload={
                        "order_id": order_id,
                        "reservation_id": reservation_id,
                        "status": "PENDING",
                    },
                    stream="order:events",
                )
            )
            await session.flush()

    # 3. Confirm reservation via inventory service.
    reservation_confirmed = await _confirm_reservation(reservation_id)
    if not reservation_confirmed:
        # Compensate: order CANCELLED, no stock was reserved (or already released).
        async with SessionLocal() as session:
            async with session.begin():
                result = await session.execute(
                    select(Order).where(Order.id == order_id).with_for_update()
                )
                order = result.scalar_one_or_none()
                if order and order.status == "PENDING":
                    order.status = "CANCELLED"
                    order.cancelled_at = datetime.now(timezone.utc)
                    order.cancellation_reason = "reservation_confirm_failed"
                    order.version += 1

                    session.add(
                        Outbox(
                            aggregate_type="order",
                            aggregate_id=order_id,
                            event_type="OrderCancelled",
                            payload={
                                "order_id": order_id,
                                "reason": "reservation_confirm_failed",
                            },
                            stream="order:events",
                        )
                    )

        response = {
            "id": order_id,
            "status": "CANCELLED",
            "reason": "reservation_confirm_failed",
        }
        await save_idempotency(idempotency_key, order_id, 409, response)
        return 409, response

    # 4. Move order to AWAITING_PAYMENT.
    async with SessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                select(Order).where(Order.id == order_id).with_for_update()
            )
            order = result.scalar_one_or_none()
            if order:
                order.status = "AWAITING_PAYMENT"
                order.version += 1

    # 5. Create payment intent.
    intent_id = await _create_payment_intent(order_id, reservation_id, total_cents)
    if intent_id is None:
        # Payment service unavailable — cancel order and release reservation.
        await _release_reservation(reservation_id, "payment_service_unavailable")

        async with SessionLocal() as session:
            async with session.begin():
                result = await session.execute(
                    select(Order).where(Order.id == order_id).with_for_update()
                )
                order = result.scalar_one_or_none()
                if order and order.status == "AWAITING_PAYMENT":
                    order.status = "CANCELLED"
                    order.cancelled_at = datetime.now(timezone.utc)
                    order.cancellation_reason = "payment_service_unavailable"
                    order.version += 1

                    session.add(
                        Outbox(
                            aggregate_type="order",
                            aggregate_id=order_id,
                            event_type="OrderCancelled",
                            payload={
                                "order_id": order_id,
                                "reason": "payment_service_unavailable",
                            },
                            stream="order:events",
                        )
                    )

        response = {
            "id": order_id,
            "status": "CANCELLED",
            "reason": "payment_service_unavailable",
        }
        await save_idempotency(idempotency_key, order_id, 502, response)
        return 502, response

    # 6. Wait for payment webhook (with timeout).
    saga_event = await _get_saga_event(order_id)
    try:
        await asyncio.wait_for(saga_event.wait(), timeout=PAYMENT_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        # Webhook never arrived — compensate: release reservation, cancel order.
        await _release_reservation(reservation_id, "payment_timeout")

        async with SessionLocal() as session:
            async with session.begin():
                result = await session.execute(
                    select(Order).where(Order.id == order_id).with_for_update()
                )
                order = result.scalar_one_or_none()
                if order and order.status == "AWAITING_PAYMENT":
                    order.status = "CANCELLED"
                    order.cancelled_at = datetime.now(timezone.utc)
                    order.cancellation_reason = "payment_timeout"
                    order.version += 1

                    session.add(
                        Outbox(
                            aggregate_type="order",
                            aggregate_id=order_id,
                            event_type="OrderCancelled",
                            payload={
                                "order_id": order_id,
                                "reason": "payment_timeout",
                            },
                            stream="order:events",
                        )
                    )

        response = {
            "id": order_id,
            "status": "CANCELLED",
            "reason": "payment_timeout",
        }
        await save_idempotency(idempotency_key, order_id, 504, response)
        return 504, response

    # 7. Webhook arrived — read final order status.
    async with SessionLocal() as session:
        result = await session.execute(select(Order).where(Order.id == order_id))
        order = result.scalar_one_or_none()

    if order is None:
        response = {"id": order_id, "status": "UNKNOWN", "reason": "order_not_found"}
        await save_idempotency(idempotency_key, order_id, 404, response)
        return 404, response

    response = {
        "id": order.id,
        "status": order.status,
    }
    status_code = 200 if order.status == "CONFIRMED" else 200
    await save_idempotency(idempotency_key, order_id, status_code, response)
    return status_code, response


async def handle_payment_webhook(
    order_id: str,
    paid: bool,
    reason: Optional[str] = None,
) -> None:
    """Called by the webhook endpoint when the payment mock notifies us.

    Sets the saga event so the waiting checkout endpoint can proceed.
    """
    async with SessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                select(Order).where(Order.id == order_id).with_for_update()
            )
            order = result.scalar_one_or_none()
            if order is None:
                return
            if order.status != "AWAITING_PAYMENT":
                return  # already resolved — idempotent

            if paid:
                order.status = "CONFIRMED"
                order.confirmed_at = datetime.now(timezone.utc)
                order.version += 1
                session.add(
                    Outbox(
                        aggregate_type="order",
                        aggregate_id=order_id,
                        event_type="OrderConfirmed",
                        payload={"order_id": order_id},
                        stream="order:events",
                    )
                )
            else:
                order.status = "CANCELLED"
                order.cancelled_at = datetime.now(timezone.utc)
                order.cancellation_reason = reason or "payment_failed"
                order.version += 1
                # Release the reservation (compensation).
                await _release_reservation(order.reservation_id, reason or "payment_failed")
                session.add(
                    Outbox(
                        aggregate_type="order",
                        aggregate_id=order_id,
                        event_type="OrderCancelled",
                        payload={
                            "order_id": order_id,
                            "reason": reason or "payment_failed",
                        },
                        stream="order:events",
                    )
                )

    # Signal the waiting checkout endpoint.
    await _set_saga_event(order_id)
