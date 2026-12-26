"""Redis Streams helpers for outbox publishing and idempotent consumption."""

import json
import os
from typing import Any, Dict, List, Optional

import redis.asyncio as redis


def get_client() -> redis.Redis:
    """Create a new Redis client per call.

    Creating a new client per call avoids binding a connection pool to a single
    event loop, which causes "Event loop is closed" errors when the same client
    is used across asyncio.TestClient or multiple event loops (common in tests
    and reload scenarios). The overhead is minimal: connections are created
    lazily on first use.
    """
    return redis.from_url(
        os.getenv("REDIS_URL", "redis://redis:6379/0"),
        decode_responses=True,
    )


async def xadd(stream: str, fields: Dict[str, Any], max_len: Optional[int] = None) -> str:
    """Append an event to a Redis Stream. Returns the stream entry ID."""
    client = get_client()
    payload = {k: json.dumps(v) if not isinstance(v, str) else v for k, v in fields.items()}
    entry_id = await client.xadd(stream, payload, maxlen=max_len)
    return entry_id


async def xread_group(
    stream: str,
    group: str,
    consumer: str,
    count: int = 10,
    block_ms: int = 5000,
) -> List[Dict[str, Any]]:
    """Read new messages for a consumer group. Returns parsed event dicts."""
    client = get_client()
    messages = await client.xreadgroup(
        groupname=group,
        consumername=consumer,
        streams={stream: ">"},
        count=count,
        block=block_ms,
    )
    results = []
    for _, entries in messages:
        for entry_id, fields in entries:
            results.append(
                {
                    "id": entry_id,
                    **{k: _parse_field(v) for k, v in fields.items()},
                }
            )
    return results


async def xack(stream: str, group: str, entry_id: str) -> None:
    """Acknowledge a processed message in a consumer group."""
    client = get_client()
    await client.xack(stream, group, entry_id)


async def ensure_group(stream: str, group: str) -> None:
    """Create a consumer group if it does not exist."""
    client = get_client()
    try:
        await client.xgroup_create(stream, group, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def _parse_field(value: str) -> Any:
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return value
