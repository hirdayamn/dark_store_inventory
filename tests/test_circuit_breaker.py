"""Tests for the circuit breaker (no Redis required).
Run: python3 tests/test_circuit_breaker.py
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from services.pkg.circuitbreaker import CircuitBreaker, CircuitOpenError


async def test_closed_state_passes_through():
    """Calls succeed when the circuit is CLOSED; failures increment counter."""
    cb = CircuitBreaker(name="test", failure_threshold=3, recovery_timeout=1.0)

    async def func():
        return "ok"

    result = await cb.call(func)
    assert result == "ok"
    assert cb.state.name == "CLOSED"
    assert cb._failure_count == 0
    print("✅ Circuit breaker: CLOSED state passes calls through")


async def test_open_state_after_failures():
    """Repeated failures trip the circuit OPEN; subsequent calls fail fast."""
    cb = CircuitBreaker(name="test", failure_threshold=2, recovery_timeout=10.0)

    async def failing_func():
        raise ValueError("boom")

    # Trip the breaker.
    for _ in range(2):
        try:
            await cb.call(failing_func)
        except ValueError:
            pass

    assert cb.state.name == "OPEN"

    # Next call should fail fast without invoking the function.
    try:
        await cb.call(failing_func)
        assert False, "Should have raised CircuitOpenError"
    except CircuitOpenError:
        pass
    print("✅ Circuit breaker: OPEN state rejects calls fast")


async def test_half_open_recovery():
    """After recovery timeout, a HALF_OPEN trial call can close the circuit."""
    cb = CircuitBreaker(name="test", failure_threshold=1, recovery_timeout=0.1)

    async def failing_func():
        raise ValueError("boom")

    # Trip OPEN.
    try:
        await cb.call(failing_func)
    except ValueError:
        pass
    assert cb.state.name == "OPEN"

    # Wait for recovery timeout.
    await asyncio.sleep(0.15)

    # HALF_OPEN: a success closes the circuit.
    async def success_func():
        return "recovered"

    result = await cb.call(success_func)
    assert result == "recovered"
    assert cb.state.name == "CLOSED"
    print("✅ Circuit breaker: HALF_OPEN recovery closes on success")


async def test_half_open_failure_reopens():
    """A failure in HALF_OPEN re-opens the circuit immediately."""
    cb = CircuitBreaker(name="test", failure_threshold=1, recovery_timeout=0.1)

    async def failing_func():
        raise ValueError("boom")

    # Trip OPEN.
    try:
        await cb.call(failing_func)
    except ValueError:
        pass
    assert cb.state.name == "OPEN"

    await asyncio.sleep(0.15)

    # Failure in HALF_OPEN re-opens.
    try:
        await cb.call(failing_func)
    except ValueError:
        pass
    assert cb.state.name == "OPEN"
    print("✅ Circuit breaker: HALF_OPEN failure re-opens the circuit")


async def main():
    await test_closed_state_passes_through()
    await test_open_state_after_failures()
    await test_half_open_recovery()
    await test_half_open_failure_reopens()
    print("\n✅ All circuit breaker tests PASSED")


if __name__ == "__main__":
    asyncio.run(main())
