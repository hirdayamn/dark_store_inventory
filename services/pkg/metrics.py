"""RED metrics (Request rate, Error rate, Duration) for all Blinkut services.

Uses prometheus_client. Each service records:
- `blinkut_requests_total` — counter, labels: service, endpoint, method, status
- `blinkut_request_duration_seconds` — histogram, labels: service, endpoint, method
- `blinkut_errors_total` — counter, labels: service, endpoint, method, error_type

A `MetricsMiddleware` FastAPI/Starlette middleware automatically records every
HTTP request. Each service also exposes a `/metrics` endpoint.
"""

import time
from typing import Callable

from fastapi import Request, Response
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import PlainTextResponse


# ── Metrics ─────────────────────────────────────────────────────────────────

REQUEST_COUNT = Counter(
    "blinkut_requests_total",
    "Total HTTP requests",
    ["service", "endpoint", "method", "status"],
)

REQUEST_DURATION = Histogram(
    "blinkut_request_duration_seconds",
    "HTTP request duration in seconds",
    ["service", "endpoint", "method"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)

ERROR_COUNT = Counter(
    "blinkut_errors_total",
    "Total HTTP errors (4xx/5xx)",
    ["service", "endpoint", "method", "error_type"],
)


class MetricsMiddleware(BaseHTTPMiddleware):
    """Records RED metrics for every HTTP request."""

    def __init__(self, app, service_name: str):
        super().__init__(app)
        self.service_name = service_name

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        start = time.perf_counter()
        endpoint = request.url.path
        method = request.method

        try:
            response: Response = await call_next(request)
            status = str(response.status_code)
            duration = time.perf_counter() - start

            REQUEST_COUNT.labels(
                service=self.service_name,
                endpoint=endpoint,
                method=method,
                status=status,
            ).inc()
            REQUEST_DURATION.labels(
                service=self.service_name,
                endpoint=endpoint,
                method=method,
            ).observe(duration)

            if 400 <= response.status_code < 600:
                error_type = "client_error" if response.status_code < 500 else "server_error"
                ERROR_COUNT.labels(
                    service=self.service_name,
                    endpoint=endpoint,
                    method=method,
                    error_type=error_type,
                ).inc()

            return response
        except Exception:
            duration = time.perf_counter() - start
            REQUEST_COUNT.labels(
                service=self.service_name,
                endpoint=endpoint,
                method=method,
                status="500",
            ).inc()
            REQUEST_DURATION.labels(
                service=self.service_name,
                endpoint=endpoint,
                method=method,
            ).observe(duration)
            ERROR_COUNT.labels(
                service=self.service_name,
                endpoint=endpoint,
                method=method,
                error_type="server_error",
            ).inc()
            raise


def metrics_endpoint() -> PlainTextResponse:
    """Return the Prometheus text exposition format for all metrics."""
    return PlainTextResponse(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST,
    )
