"""Payment mock service: intent endpoint + delayed signed webhooks + failure injection."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel

from services.pkg.logger import configure_logging
from services.pkg.correlation import CorrelationMiddleware
from services.pkg.metrics import MetricsMiddleware, metrics_endpoint
from services.payment.app.database import engine, Base
from services.payment.app.service import create_payment_intent

logger = configure_logging("payment")


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("Payment mock service started")
    yield
    logger.info("Payment mock service stopped")


app = FastAPI(title="Blinkut Payment Mock", version="0.1.0", lifespan=lifespan)
app.add_middleware(CorrelationMiddleware)
app.add_middleware(MetricsMiddleware, service_name="payment")


class PaymentIntentRequest(BaseModel):
    order_id: str
    reservation_id: str
    amount_cents: int


class PaymentIntentResponse(BaseModel):
    intent_id: str
    status: str
    webhook_delay_seconds: int


@app.get("/health")
async def health():
    return {"status": "ok", "service": "payment"}


@app.get("/metrics")
async def metrics():
    return metrics_endpoint()


@app.post("/api/payments/intent", response_model=PaymentIntentResponse)
async def create_intent(req: PaymentIntentRequest):
    """Create a payment intent. Schedules a delayed, signed webhook to checkout.

    Webhooks may be delayed (1-10s) and sometimes fail (configurable rate)
    to simulate a real payment provider.
    """
    result = await create_payment_intent(
        order_id=req.order_id,
        reservation_id=req.reservation_id,
        amount_cents=req.amount_cents,
    )
    return PaymentIntentResponse(**result)
