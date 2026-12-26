"""Correlation ID middleware and context helpers."""

from typing import Optional
from uuid import uuid4

from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware


CORRELATION_HEADER = "X-Request-ID"


def generate_correlation_id() -> str:
    return uuid4().hex


class CorrelationMiddleware(BaseHTTPMiddleware):
    """Ensures every request has a correlation ID and echoes it back in responses."""

    async def dispatch(self, request: Request, call_next):
        correlation_id = request.headers.get(CORRELATION_HEADER) or generate_correlation_id()
        request.state.correlation_id = correlation_id

        response: Response = await call_next(request)
        response.headers[CORRELATION_HEADER] = correlation_id
        return response


def get_correlation_id(request: Request) -> str:
    return getattr(request.state, "correlation_id", "-")
