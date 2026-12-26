"""Circuit breaker for downstream HTTP calls.

States:
- CLOSED: calls flow through; failures increment a counter.
- OPEN: calls fail fast with `CircuitOpenError` until recovery timeout elapses.
- HALF_OPEN: a limited number of trial calls are allowed; success closes
  the breaker, failure re-opens it.

Intended for checkout's HTTP calls to inventory and payment so that a
slow or down dependency fails fast instead of exhausting the request
timeout and cascading.
"""

import time
from enum import Enum
from typing import Any, Callable, Optional


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitOpenError(Exception):
    """Raised when the circuit breaker is OPEN and the call is rejected."""


class CircuitBreaker:
    """Simple async circuit breaker."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_max_calls: int = 1,
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max_calls = half_open_max_calls

        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._last_failure_time: Optional[float] = None
        self._half_open_calls = 0

    @property
    def state(self) -> CircuitState:
        return self._state

    async def call(self, func: Callable, *args, **kwargs) -> Any:
        """Execute `func(*args, **kwargs)` through the circuit breaker.

        On circuit OPEN, raises `CircuitOpenError` without calling `func`.
        On failure, increments the failure counter and may trip OPEN.
        """
        self._maybe_transition()

        if self._state == CircuitState.OPEN:
            raise CircuitOpenError(f"circuit {self.name} is OPEN")

        try:
            result = await func(*args, **kwargs)
        except Exception:
            self._record_failure()
            raise

        self._record_success()
        return result

    # -- internal ---------------------------------------------------------

    def _maybe_transition(self) -> None:
        now = time.time()

        if self._state == CircuitState.OPEN:
            if (
                self._last_failure_time is not None
                and now - self._last_failure_time >= self.recovery_timeout
            ):
                self._state = CircuitState.HALF_OPEN
                self._half_open_calls = 0

    def _record_failure(self) -> None:
        now = time.time()
        self._failure_count += 1
        self._last_failure_time = now

        if self._state == CircuitState.HALF_OPEN:
            self._state = CircuitState.OPEN
        elif self._failure_count >= self.failure_threshold:
            self._state = CircuitState.OPEN

    def _record_success(self) -> None:
        if self._state == CircuitState.HALF_OPEN:
            self._half_open_calls += 1
            if self._half_open_calls >= self.half_open_max_calls:
                self._state = CircuitState.CLOSED
                self._failure_count = 0
                self._last_failure_time = None
        elif self._state == CircuitState.CLOSED:
            self._failure_count = 0
            self._last_failure_time = None
