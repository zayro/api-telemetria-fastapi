from __future__ import annotations

import json
from datetime import datetime

try:
    from opentelemetry import trace
except ImportError:
    trace = None

try:
    from redis.asyncio import Redis
except ImportError:
    Redis = None

from src.domain.model.models import Item


CACHE_KEY = "test:items"


class RedisItemsCache:
    def __init__(self, client: Redis, tracer: trace.Tracer):
        self._client = client
        self._tracer = tracer

    async def get(self) -> list[Item] | None:
        with self._tracer.start_as_current_span("test.cache_lookup") as span:
            span.set_attribute("db.system", "redis")
            cached = await self._client.get(CACHE_KEY)
        if cached is None:
            return None
        values = json.loads(cached)
        return [
            Item(
                id=value["id"],
                name=value["name"],
                created_at=datetime.fromisoformat(value["created_at"]),
            )
            for value in values
        ]

    async def set(self, items: list[Item], ttl_seconds: int) -> None:
        payload = json.dumps(
            [
                {
                    "id": item.id,
                    "name": item.name,
                    "created_at": item.created_at.isoformat(),
                }
                for item in items
            ],
            separators=(",", ":"),
        )
        await self._client.set(CACHE_KEY, payload, ex=ttl_seconds)

    async def invalidate(self) -> None:
        await self._client.delete(CACHE_KEY)
