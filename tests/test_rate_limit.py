"""Tests for the Redis sliding-window rate limiter.

Requires: local Redis running at redis://localhost:6379/0.
Run: REDIS_URL=redis://localhost:6379/0 python3 tests/test_rate_limit.py
"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import redis.asyncio as redis
from services.pkg.ratelimit import RateLimiter


async def test_allows_up_to_limit():
    """Requests up to the limit are allowed; the next is rejected."""
    limiter = RateLimiter()
    client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    key = "ratelimit:test-user:/api/test"
    await client.delete(key)

    try:
        limit = 3
        for i in range(limit):
            allowed, retry_after = await limiter.is_allowed(
                "test-user", "/api/test", limit, 60
            )
            assert allowed is True, f"Request {i+1} should be allowed"
            assert retry_after is None

        # One past the limit -> rejected.
        allowed, retry_after = await limiter.is_allowed(
            "test-user", "/api/test", limit, 60
        )
        assert allowed is False, "Request past limit should be rejected"
        assert retry_after is not None and retry_after >= 1
        print("✅ Rate limit: allows up to limit, rejects beyond with retry_after")

    finally:
        await client.delete(key)
        await client.aclose()


async def test_per_identifier_isolation():
    """Different identifiers get separate rate-limit buckets."""
    limiter = RateLimiter()
    client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    await client.delete("ratelimit:user-a:/api/test")
    await client.delete("ratelimit:user-b:/api/test")

    try:
        limit = 1
        allowed, _ = await limiter.is_allowed("user-a", "/api/test", limit, 60)
        assert allowed is True
        # user-b still has their own slot (different key).
        allowed, _ = await limiter.is_allowed("user-b", "/api/test", limit, 60)
        assert allowed is True
        # user-a is now at limit.
        allowed, _ = await limiter.is_allowed("user-a", "/api/test", limit, 60)
        assert allowed is False
        print("✅ Rate limit: per-identifier isolation works")

    finally:
        await client.delete("ratelimit:user-a:/api/test")
        await client.delete("ratelimit:user-b:/api/test")
        await client.aclose()


async def test_per_endpoint_isolation():
    """Different endpoints get separate rate-limit buckets for the same user."""
    limiter = RateLimiter()
    client = redis.from_url("redis://localhost:6379/0", decode_responses=True)
    await client.delete("ratelimit:user-x:/api/reserve")
    await client.delete("ratelimit:user-x:/api/checkout")

    try:
        limit = 1
        allowed, _ = await limiter.is_allowed("user-x", "/api/reserve", limit, 60)
        assert allowed is True
        allowed, _ = await limiter.is_allowed("user-x", "/api/checkout", limit, 60)
        assert allowed is True
        print("✅ Rate limit: per-endpoint isolation works")

    finally:
        await client.delete("ratelimit:user-x:/api/reserve")
        await client.delete("ratelimit:user-x:/api/checkout")
        await client.aclose()


async def main():
    await test_allows_up_to_limit()
    await test_per_identifier_isolation()
    await test_per_endpoint_isolation()
    print("\n✅ All rate limiter tests PASSED")


if __name__ == "__main__":
    asyncio.run(main())
