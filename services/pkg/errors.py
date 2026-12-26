"""Standard HTTP error envelope used by all services."""

from typing import Any, Dict, Optional
from fastapi import HTTPException


class BlinkutError(HTTPException):
    """Base error with a structured body."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Optional[Dict[str, Any]] = None,
    ):
        super().__init__(status_code=status_code, detail={"code": code, "message": message, "details": details or {}})


class NotFound(BlinkutError):
    def __init__(self, message: str = "not found", details: Optional[Dict[str, Any]] = None):
        super().__init__(status_code=404, code="not_found", message=message, details=details)


class Conflict(BlinkutError):
    def __init__(self, message: str = "conflict", details: Optional[Dict[str, Any]] = None):
        super().__init__(status_code=409, code="conflict", message=message, details=details)


class TooManyRequests(BlinkutError):
    def __init__(
        self,
        message: str = "too many requests",
        retry_after: Optional[int] = None,
        details: Optional[Dict[str, Any]] = None,
    ):
        super().__init__(status_code=429, code="too_many_requests", message=message, details=details or {})
        self.retry_after = retry_after
