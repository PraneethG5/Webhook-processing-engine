import asyncio
import json
import logging
import random
import time
from typing import Optional

import redis.asyncio as aioredis

from .models import QueuedEvent

logger = logging.getLogger(__name__)

DELAYED_RETRY_ZSET = "webhooks:delayed_retry"
STREAM_KEY = "webhooks:stream"

MOVE_READY_RETRIES_TO_STREAM_LUA = """
local zset_key = KEYS[1]
local stream_key = KEYS[2]
local max_score = ARGV[1]
local limit = tonumber(ARGV[2])

local members = redis.call('ZRANGEBYSCORE', zset_key, 0, max_score, 'LIMIT', 0, limit)
if #members == 0 then
    return 0
end

for _, raw in ipairs(members) do
    local ev = cjson.decode(raw)
    local payload_str = ev["payload_json"]
    if payload_str == nil or payload_str == cjson.null then
        payload_str = cjson.encode(ev["payload"] or {})
    end
    local idk = ev["idempotency_key"]
    if idk == nil or idk == cjson.null then
        idk = ""
    end
    redis.call('XADD', stream_key, '*',
        'event_id', tostring(ev["event_id"]),
        'tenant_id', tostring(ev["tenant_id"]),
        'idempotency_key', tostring(idk),
        'event_type', tostring(ev["event_type"] or "webhook.event"),
        'payload', tostring(payload_str),
        'received_at', tostring(ev["received_at"] or 0),
        'max_retries', tostring(ev["max_retries"] or 5),
        'attempt_count', tostring(ev["attempt_count"] or 1)
    )
    redis.call('ZREM', zset_key, raw)
end

return #members
"""

class RetryManager:
    def __init__(
        self,
        redis_client: aioredis.Redis,
        base_backoff_sec: float = 2.0,
        max_backoff_sec: float = 300.0,
    ):
        self.redis = redis_client
        self.base_backoff_sec = base_backoff_sec
        self.max_backoff_sec = max_backoff_sec
        self.move_script = self.redis.register_script(MOVE_READY_RETRIES_TO_STREAM_LUA)

    def calculate_backoff_seconds(self, attempt_number: int) -> float:
        """Calculate exponential backoff with 50-100% jitter."""
        raw_backoff = min(
            self.max_backoff_sec,
            self.base_backoff_sec * (2 ** max(0, attempt_number - 1)),
        )
        jittered = random.uniform(raw_backoff * 0.5, raw_backoff)
        return round(jittered, 2)

    async def schedule_retry(self, event: QueuedEvent) -> float:
        delay = self.calculate_backoff_seconds(event.attempt_count)
        retry_at = time.time() + delay

        record = {
            "event_id": event.event_id,
            "tenant_id": event.tenant_id,
            "idempotency_key": event.idempotency_key or "",
            "event_type": event.event_type,
            "payload_json": json.dumps(event.payload),
            "received_at": event.received_at,
            "max_retries": event.max_retries,
            "attempt_count": event.attempt_count,
        }
        await self.redis.zadd(DELAYED_RETRY_ZSET, {json.dumps(record): retry_at})
        logger.info(
            "Scheduled event %s (attempt %s/%s) for retry in %ss",
            event.event_id,
            event.attempt_count,
            event.max_retries,
            delay,
        )
        return delay

    async def process_due_retries(self, now: Optional[float] = None, limit: int = 50) -> int:
        """Atomically move up to `limit` due retry items back to webhooks:stream."""
        cutoff = time.time() if now is None else now
        moved = await self.move_script(keys=[DELAYED_RETRY_ZSET, STREAM_KEY], args=[cutoff, limit])
        return int(moved or 0)

    async def start_retry_scheduler(self, poll_interval_sec: float = 0.5):
        """Background loop moving due retries from ZSET into the active Redis Stream."""
        logger.info("[RetryScheduler] Started delayed retry poller.")
        while True:
            try:
                moved = await self.process_due_retries()
                if moved:
                    logger.info("[RetryScheduler] Re-queued %s due retry events into %s", moved, STREAM_KEY)
                await asyncio.sleep(poll_interval_sec if not moved else 0.05)
            except asyncio.CancelledError:
                logger.info("[RetryScheduler] Scheduler stopped.")
                break
            except Exception as exc:
                logger.error("[RetryScheduler] Error in retry loop: %s", exc)
                await asyncio.sleep(2.0)
