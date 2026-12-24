import json
import logging
from typing import Optional

import redis.asyncio as aioredis

from .db.database import Database
from .idempotency import IdempotencyManager
from .models import QueuedEvent

logger = logging.getLogger(__name__)

DLQ_STREAM_KEY = "webhooks:dlq"
ACTIVE_STREAM_KEY = "webhooks:stream"


class DeadLetterQueueManager:
    def __init__(
        self,
        redis_client: aioredis.Redis,
        db: Database,
        idempotency_mgr: Optional[IdempotencyManager] = None,
    ):
        self.redis = redis_client
        self.db = db
        self.idempotency_mgr = idempotency_mgr

    async def route_to_dlq(self, event: QueuedEvent, reason: str, last_error: Optional[str] = None) -> None:
        logger.warning(
            "[DLQ] Event %s for tenant %s permanently failed after %s attempts. Reason: %s",
            event.event_id,
            event.tenant_id,
            event.attempt_count,
            reason,
        )

        await self.redis.xadd(
            DLQ_STREAM_KEY,
            {
                "event_id": event.event_id,
                "tenant_id": event.tenant_id,
                "idempotency_key": event.idempotency_key or "",
                "event_type": event.event_type,
                "payload": json.dumps(event.payload),
                "received_at": event.received_at,
                "max_retries": event.max_retries,
                "attempts": event.attempt_count,
                "reason": reason,
                "last_error": last_error or "",
            },
        )

        await self.db.update_event_status(
            event_id=event.event_id,
            tenant_id=event.tenant_id,
            status="FAILED_DLQ",
            retry_count=event.attempt_count,
            failed=True,
        )
        await self.db.record_dead_letter(
            event_id=event.event_id,
            tenant_id=event.tenant_id,
            failure_reason=reason,
            total_attempts=event.attempt_count,
            last_error=last_error,
        )

    async def replay_dlq_event(self, event_id: str) -> bool:
        assert self.db.pool is not None
        query = """
            SELECT e.id, e.tenant_id, e.idempotency_key, e.event_type, e.payload, e.max_retries,
                   (EXTRACT(EPOCH FROM e.created_at) * 1000)::bigint AS received_at
            FROM webhook_events e
            JOIN dead_letter_events d ON e.id = d.event_id
            WHERE e.id = $1
        """
        async with self.db.pool.acquire() as conn:
            row = await conn.fetchrow(query, event_id)
            if not row:
                return False

            tenant_id = str(row["tenant_id"])
            idempotency_key = row["idempotency_key"] or None

            async with conn.transaction():
                await conn.execute("SELECT set_config('app.current_tenant_id', $1, true)", tenant_id)
                await conn.execute(
                    """
                    UPDATE webhook_events
                    SET status = 'REPLAYING', retry_count = 0, failed_at = NULL
                    WHERE id = $1
                    """,
                    event_id,
                )
                await conn.execute(
                    """
                    UPDATE dead_letter_events
                    SET replayed_at = NOW()
                    WHERE event_id = $1
                    """,
                    event_id,
                )

            if self.idempotency_mgr is not None:
                await self.idempotency_mgr.clear_delivered(tenant_id, idempotency_key, event_id)

            payload_str = row["payload"] if isinstance(row["payload"], str) else json.dumps(row["payload"])
            await self.redis.xadd(
                ACTIVE_STREAM_KEY,
                {
                    "event_id": str(row["id"]),
                    "tenant_id": tenant_id,
                    "idempotency_key": idempotency_key or "",
                    "event_type": row["event_type"],
                    "payload": payload_str,
                    "received_at": int(row["received_at"] or 0),
                    "max_retries": row["max_retries"],
                    "attempt_count": 0,
                },
            )
            return True
