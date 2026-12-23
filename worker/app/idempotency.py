import logging
from typing import Optional

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)


class IdempotencyManager:
    def __init__(self, redis_client: aioredis.Redis):
        self.redis = redis_client

    async def acquire_processing_lock(self, event_id: str, ttl_seconds: int = 60) -> bool:
        """Ensure only one worker handles a given event_id concurrently."""
        lock_key = f"lock:event:{event_id}"
        acquired = await self.redis.set(lock_key, "locked", nx=True, ex=ttl_seconds)
        return bool(acquired)

    async def release_processing_lock(self, event_id: str) -> None:
        lock_key = f"lock:event:{event_id}"
        await self.redis.delete(lock_key)

    async def is_already_delivered(
        self,
        tenant_id: str,
        idempotency_key: Optional[str],
        event_id: Optional[str] = None,
    ) -> bool:
        """Check whether either the event_id or client idempotency key is already delivered."""
        if event_id:
            event_key = f"idempotency:event_delivered:{event_id}"
            if await self.redis.exists(event_key) > 0:
                return True

        if not idempotency_key:
            return False

        delivered_key = f"idempotency:delivered:{tenant_id}:{idempotency_key}"
        return await self.redis.exists(delivered_key) > 0

    async def mark_delivered(
        self,
        tenant_id: str,
        idempotency_key: Optional[str],
        event_id: str,
        ttl_seconds: int = 86400 * 7,
    ) -> None:
        """Mark both event_id and optional idempotency key as delivered."""
        pipe = self.redis.pipeline()
        pipe.set(f"idempotency:event_delivered:{event_id}", "1", ex=ttl_seconds)
        if idempotency_key:
            pipe.set(f"idempotency:delivered:{tenant_id}:{idempotency_key}", event_id, ex=ttl_seconds)
        await pipe.execute()

    async def clear_delivered(
        self,
        tenant_id: str,
        idempotency_key: Optional[str],
        event_id: str,
    ) -> None:
        """Clear delivery markers before replaying a dead-letter event."""
        keys = [f"idempotency:event_delivered:{event_id}"]
        if idempotency_key:
            keys.append(f"idempotency:delivered:{tenant_id}:{idempotency_key}")
        await self.redis.delete(*keys)
