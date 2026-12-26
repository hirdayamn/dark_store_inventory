"""Gateway/edge: routing, rate limiting, waiting room, auth termination."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from fastapi import FastAPI
from services.pkg.logger import configure_logging
from services.pkg.correlation import CorrelationMiddleware
from services.pkg.ratelimit import RateLimitMiddleware
from services.pkg.metrics import MetricsMiddleware, metrics_endpoint

logger = configure_logging("gateway")

app = FastAPI(title="Blinkut Gateway", version="0.1.0")
app.add_middleware(CorrelationMiddleware)

GATEWAY_RATE_LIMIT = int(os.getenv("GATEWAY_RATE_LIMIT", "100"))
GATEWAY_WINDOW_SECONDS = int(os.getenv("GATEWAY_WINDOW_SECONDS", "60"))

app.add_middleware(
    RateLimitMiddleware,
    limit=GATEWAY_RATE_LIMIT,
    window_seconds=GATEWAY_WINDOW_SECONDS,
)

app.add_middleware(MetricsMiddleware, service_name="gateway")


@app.get("/health")
async def health():
    return {"status": "ok", "service": "gateway"}


@app.get("/metrics")
async def metrics():
    return metrics_endpoint()


@app.get("/api/stores/{store_id}/products")
async def list_products(store_id: str):
    """Stub: proxy to catalog read service."""
    return {"store_id": store_id, "products": [], "note": "stub — catalog integration in Phase 2"}
