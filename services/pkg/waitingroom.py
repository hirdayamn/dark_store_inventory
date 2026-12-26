"""Redis FIFO waiting room (token queue) per flash product.

When demand exceeds capacity for a hot product, users are placed in a
first-in-first-out queue. Only `capacity` active tokens are allowed
through at once; the rest receive `429 + Retry-After` with their queue
position.

State in Redis:
- `waitingroom:{product}:active` — sorted set of token -> expiry timestamp
- `waitingroom:{product}:queue`  — sorted set of token -> entry timestamp

A client presents its token via the `X-Waiting-Token` header. Tokens
expire after `ttl_seconds`, at which point the next queued user is
promoted. This is idempotent: the same token re-entering renews its TTL.
"""

import time
import uuid
from typing import Optional, Tuple

from services.pkg.streams import get_client


class WaitingRoom:
    """Redis-backed FIFO token queue for flash-sale products."""

    def __init__(self, client=None):
        self._redis = client

    async def _client(self):
        if self._redis is not None:
            return self._redis
        return get_client()

    async def check_or_enter(
        self,
        product: str,
        token: Optional[str],
        capacity: int,
        ttl_seconds: int = 300,
    ) -> Tuple[str, bool, Optional[int], Optional[int]]:
        """Return (token, allowed, position, retry_after).

        - `token`: the user's token (existing or newly issued)
        - `allowed`: whether the request may proceed
        - `position`: 1-indexed queue position when waiting, else None
        - `retry_after`: seconds to wait before retrying, else None
        """
        client = await self._client()
        now = time.time()
        active_key = f"waitingroom:{product}:active"
        queue_key = f"waitingroom:{product}:queue"

        # 1. Expire stale active tokens (score = expiry < now).
        await client.zremrangebyscore(active_key, 0, now)

        # 2. Promote queued users into active slots until capacity reached.
        active_count = await client.zcard(active_key)
        if active_count < capacity:
            slots_free = capacity - active_count
            # Pop oldest queued users (lowest entry timestamp first).
            queued = await client.zrange(queue_key, 0, slots_free - 1)
            for queued_token in queued:
                await client.zadd(active_key, {queued_token: now + ttl_seconds})
                await client.zrem(queue_key, queued_token)
            active_count = await client.zcard(active_key)

        # 3. If the user already has an active token, renew and allow.
        if token:
            score = await client.zscore(active_key, token)
            if score is not None and score > now:
                await client.zadd(active_key, {token: now + ttl_seconds})
                return token, True, None, None
            # Token expired or missing: remove from queue too.
            await client.zrem(queue_key, token)

        # 4. Try to issue a new active token.
        active_count = await client.zcard(active_key)
        if active_count < capacity:
            new_token = token or str(uuid.uuid4())
            await client.zadd(active_key, {new_token: now + ttl_seconds})
            return new_token, True, None, None

        # 5. Capacity full: join the FIFO queue.
        new_token = token or str(uuid.uuid4())
        await client.zadd(queue_key, {new_token: now})

        position = await client.zrank(queue_key, new_token)
        position = (position or 0) + 1  # 1-indexed

        # Estimate retry-after: one TTL cycle per position ahead.
        ahead = position - 1
        retry_after = max(1, ahead * ttl_seconds // max(capacity, 1))

        return new_token, False, position, retry_after
