"""Tests for the Redis FIFO waiting room token queue.

Requires: local Redis running at redis://localhost:6379/0.
Run: REDIS_URL=redis://localhost:6379/0 python3 tests/test_waiting_room.py
"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import redis.asyncio as redis
from services.pkg.waitingroom import WaitingRoom


async def test_capacity_enforced():
    """Up to `capacity` active tokens are allowed; beyond → waiting."""
    room = WaitingRoom()
    client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    product = "wr-product-1"
    await client.delete(f"waitingroom:{product}:active", f"waitingroom:{product}:queue")

    try:
        capacity = 3
        for i in range(capacity):
            token, allowed, pos, ra = await room.check_or_enter(
                product, None, capacity, 300
            )
            assert allowed is True, f"Token {i+1} should be allowed"
            assert pos is None
            assert ra is None

        # Beyond capacity -> queued.
        token, allowed, pos, ra = await room.check_or_enter(
            product, None, capacity, 300
        )
        assert allowed is False, "Beyond capacity should not be allowed"
        assert pos is not None and pos >= 1
        assert ra is not None and ra >= 1
        print("✅ Waiting room: capacity enforced, queue assigns position")

    finally:
        await client.delete(f"waitingroom:{product}:active", f"waitingroom:{product}:queue")
        await client.aclose()


async def test_token_renewal():
    """Presenting an active token renews its TTL and stays allowed."""
    room = WaitingRoom()
    client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    product = "wr-product-2"
    await client.delete(f"waitingroom:{product}:active")

    try:
        token, allowed, _, _ = await room.check_or_enter(product, None, 5, 300)
        assert allowed is True

        # Re-present the same token → still allowed, TTL renewed.
        token2, allowed2, _, _ = await room.check_or_enter(product, token, 5, 300)
        assert token2 == token
        assert allowed2 is True

        score = await client.zscore(f"waitingroom:{product}:active", token)
        assert score is not None and score > time.time()
        print("✅ Waiting room: active token renewal works")

    finally:
        await client.delete(f"waitingroom:{product}:active")
        await client.aclose()


async def test_fifo_order():
    """Queue position is FIFO: first to join is first in line."""
    room = WaitingRoom()
    client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    product = "wr-product-3"
    await client.delete(f"waitingroom:{product}:active", f"waitingroom:{product}:queue")

    try:
        capacity = 1
        t1, a1, _, _ = await room.check_or_enter(product, None, capacity, 300)
        assert a1 is True

        t2, a2, p2, _ = await room.check_or_enter(product, None, capacity, 300)
        assert a2 is False and p2 == 1

        t3, a3, p3, _ = await room.check_or_enter(product, None, capacity, 300)
        assert a3 is False and p3 == 2

        order = await client.zrange(f"waitingroom:{product}:queue", 0, -1)
        assert order == [t2, t3], f"Expected FIFO [t2, t3], got {order}"
        print("✅ Waiting room: FIFO queue order preserved")

    finally:
        await client.delete(f"waitingroom:{product}:active", f"waitingroom:{product}:queue")
        await client.aclose()


async def main():
    await test_capacity_enforced()
    await test_token_renewal()
    await test_fifo_order()
    print("\n✅ All waiting room tests PASSED")


if __name__ == "__main__":
    asyncio.run(main())
