import asyncio
import json
import logging
import os
import socket
from typing import Any, Dict, Optional

import redis.asyncio as aioredis
from prometheus_client import Counter, Gauge, Histogram

from .db.database import Database
from .dispatcher import WebhookDispatcher
from .dlq import DeadLetterQueueManager
from .idempotency import IdempotencyManager
from .models import QueuedEvent
from .retry import RetryManager

logger = logging.getLogger(__name__)

STREAM_KEY = "webhooks:stream"
GROUP_NAME = "webhook_workers"

DELIVERY_TOTAL = Counter("worker_webhook_deliveries_total", "Webhook delivery results", ["tenant_id", "status"])
DELIVERY_LATENCY = Histogram("worker_webhook_delivery_latency_seconds", "Outbound HTTP delivery latency", ["tenant_id"])
RETRIES_SCHEDULED_TOTAL = Counter("worker_retries_scheduled_total", "Scheduled retries", ["tenant_id"])
DLQ_ROUTED_TOTAL = Counter("worker_dlq_routed_total", "Events moved to DLQ", ["tenant_id"])
IN_FLIGHT_GAUGE = Gauge("worker_in_flight_deliveries", "Current concurrent webhook deliveries in flight")


class StreamConsumer:
    def __init__(
        self,
        redis_client: aioredis.Redis,
        db: Database,
        dispatcher: WebhookDispatcher,
        retry_mgr: RetryManager,
        dlq_mgr: DeadLetterQueueManager,
        idempotency_mgr: IdempotencyManager,
        consumer_name: Optional[str] = None,
        max_concurrency: Optional[int] = None,
        autoclaim_interval_sec: Optional[float] = None,
        autoclaim_min_idle_ms: Optional[int] = None,
    ):
        self.redis = redis_client
        self.db = db
        self.dispatcher = dispatcher
        self.retry_mgr = retry_mgr
        self.dlq_mgr = dlq_mgr
        self.idempotency_mgr = idempotency_mgr
        self.consumer_name = consumer_name or f"worker-{socket.gethostname()}-{os.getpid()}"
        self.max_concurrency = max(1, max_concurrency or int(os.getenv("WORKER_CONCURRENCY", "25")))
        self.autoclaim_interval_sec = (
            autoclaim_interval_sec
            if autoclaim_interval_sec is not None
            else float(os.getenv("AUTOCLAIM_INTERVAL_SEC", "5.0"))
        )
        self.autoclaim_min_idle_ms = (
            autoclaim_min_idle_ms
            if autoclaim_min_idle_ms is not None
            else int(os.getenv("AUTOCLAIM_MIN_IDLE_MS", "15000"))
        )
        self.is_running = False
        self._in_flight: set[asyncio.Task[None]] = set()
        self._semaphore = asyncio.Semaphore(self.max_concurrency)

    async def setup_consumer_group(self) -> None:
        try:
            await self.redis.xgroup_create(STREAM_KEY, GROUP_NAME, id="0", mkstream=True)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def _spawn_message_task(self, msg_id: str | bytes, raw_fields: Dict[bytes | str, bytes | str]) -> None:
        task = asyncio.create_task(self._process_bounded(msg_id, raw_fields))
        self._in_flight.add(task)
        IN_FLIGHT_GAUGE.set(len(self._in_flight))

        def _cleanup(done_task: asyncio.Task[None]) -> None:
            self._in_flight.discard(done_task)
            IN_FLIGHT_GAUGE.set(len(self._in_flight))
            if not done_task.cancelled() and done_task.exception() is not None:
                logger.error("Unhandled worker task exception: %s", done_task.exception(), exc_info=done_task.exception())

        task.add_done_callback(_cleanup)

    async def _process_bounded(self, msg_id: str | bytes, raw_fields: Dict[bytes | str, bytes | str]) -> None:
        async with self._semaphore:
            await self.process_message(msg_id, raw_fields)

    async def stop(self, drain_timeout: float = 15.0) -> None:
        """Stop reading new messages and wait for active deliveries to drain cleanly."""
        self.is_running = False
        if not self._in_flight:
            return
        logger.info("Draining %s in-flight webhook deliveries...", len(self._in_flight))
        done, pending = await asyncio.wait(list(self._in_flight), timeout=drain_timeout)
        if pending:
            logger.warning("Drain timeout reached with %s deliveries still pending; cancelling remaining tasks", len(pending))
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

    async def start(self) -> None:
        self.is_running = True
        await self.setup_consumer_group()
        logger.info(
            "consumer %s listening on %s (concurrency=%s, autoclaim_idle_ms=%s)",
            self.consumer_name,
            STREAM_KEY,
            self.max_concurrency,
            self.autoclaim_min_idle_ms,
        )

        last_autoclaim_time = 0.0

        while self.is_running:
            try:
                if len(self._in_flight) >= self.max_concurrency:
                    await asyncio.wait(list(self._in_flight), return_when=asyncio.FIRST_COMPLETED)
                    continue

                now = asyncio.get_running_loop().time()
                if now - last_autoclaim_time >= self.autoclaim_interval_sec:
                    last_autoclaim_time = now
                    try:
                        avail = max(1, min(10, self.max_concurrency - len(self._in_flight)))
                        claim_res = await self.redis.xautoclaim(
                            STREAM_KEY,
                            GROUP_NAME,
                            self.consumer_name,
                            self.autoclaim_min_idle_ms,
                            "0-0",
                            count=avail,
                        )
                        if claim_res and len(claim_res) > 1 and claim_res[1]:
                            logger.warning("Reclaimed %s pending messages from stalled workers.", len(claim_res[1]))
                            for msg_id, raw_fields in claim_res[1]:
                                if not self.is_running:
                                    break
                                self._spawn_message_task(msg_id, raw_fields)
                    except Exception as exc:
                        logger.warning("autoclaim error: %s", exc)

                if not self.is_running:
                    break

                batch_count = max(1, min(25, self.max_concurrency - len(self._in_flight)))
                entries = await self.redis.xreadgroup(
                    GROUP_NAME,
                    self.consumer_name,
                    {STREAM_KEY: ">"},
                    count=batch_count,
                    block=1000,
                )

                if not entries:
                    continue

                for _, messages in entries:
                    for msg_id, raw_fields in messages:
                        if not self.is_running:
                            break
                        self._spawn_message_task(msg_id, raw_fields)

            except asyncio.CancelledError:
                self.is_running = False
                break
            except Exception as exc:
                logger.error("consumer error: %s", exc, exc_info=True)
                await asyncio.sleep(1.0)

        await self.stop()

    async def process_message(self, msg_id: str | bytes, raw_fields: Dict[bytes | str, bytes | str]) -> None:
        fields = {
            (k.decode("utf-8") if isinstance(k, bytes) else k): (v.decode("utf-8") if isinstance(v, bytes) else v)
            for k, v in raw_fields.items()
        }

        stream_msg_id = msg_id.decode("utf-8") if isinstance(msg_id, bytes) else str(msg_id)

        try:
            event = QueuedEvent(
                event_id=fields["event_id"],
                tenant_id=fields["tenant_id"],
                idempotency_key=fields.get("idempotency_key") or None,
                event_type=fields.get("event_type", "webhook.event"),
                payload=json.loads(fields["payload"]),
                received_at=int(fields.get("received_at", 0)),
                max_retries=int(fields.get("max_retries", 5)),
                attempt_count=int(fields.get("attempt_count", 0)),
                stream_message_id=stream_msg_id,
            )
        except Exception as exc:
            logger.error("malformed stream entry %s: %s", stream_msg_id, exc)
            await self.redis.xack(STREAM_KEY, GROUP_NAME, stream_msg_id)
            return

        if await self.idempotency_mgr.is_already_delivered(
            event.tenant_id, event.idempotency_key, event_id=event.event_id
        ):
            await self.redis.xack(STREAM_KEY, GROUP_NAME, stream_msg_id)
            return

        locked = await self.idempotency_mgr.acquire_processing_lock(event.event_id, ttl_seconds=30)
        if not locked:
            return

        try:
            if await self.db.is_event_delivered(event.event_id, event.tenant_id):
                await self.idempotency_mgr.mark_delivered(event.tenant_id, event.idempotency_key, event.event_id)
                await self.redis.xack(STREAM_KEY, GROUP_NAME, stream_msg_id)
                return

            tenant = await self.db.get_tenant(event.tenant_id)
            if not tenant:
                await self.dlq_mgr.route_to_dlq(event, reason="TENANT_NOT_FOUND")
                await self.redis.xack(STREAM_KEY, GROUP_NAME, stream_msg_id)
                return

            delivery_result, headers = await self.dispatcher.dispatch(tenant, event)
            DELIVERY_LATENCY.labels(tenant_id=event.tenant_id).observe(delivery_result.latency_ms / 1000.0)

            await self.db.record_delivery_attempt(
                event_id=event.event_id,
                tenant_id=event.tenant_id,
                attempt_number=event.attempt_count + 1,
                destination_url=tenant.destination_url,
                request_headers=headers,
                result=delivery_result,
            )

            if delivery_result.success:
                DELIVERY_TOTAL.labels(tenant_id=event.tenant_id, status="success").inc()
                await self.db.update_event_status(
                    event_id=event.event_id,
                    tenant_id=event.tenant_id,
                    status="DELIVERED",
                    retry_count=event.attempt_count,
                    delivered=True,
                )
                await self.idempotency_mgr.mark_delivered(event.tenant_id, event.idempotency_key, event.event_id)
                await self.redis.xack(STREAM_KEY, GROUP_NAME, stream_msg_id)

            else:
                DELIVERY_TOTAL.labels(tenant_id=event.tenant_id, status="failed").inc()
                event.attempt_count += 1

                if event.attempt_count < event.max_retries:
                    RETRIES_SCHEDULED_TOTAL.labels(tenant_id=event.tenant_id).inc()
                    await self.retry_mgr.schedule_retry(event)
                    await self.db.update_event_status(
                        event_id=event.event_id,
                        tenant_id=event.tenant_id,
                        status="RETRYING",
                        retry_count=event.attempt_count,
                    )
                    await self.redis.xack(STREAM_KEY, GROUP_NAME, stream_msg_id)
                else:
                    DLQ_ROUTED_TOTAL.labels(tenant_id=event.tenant_id).inc()
                    await self.dlq_mgr.route_to_dlq(
                        event,
                        reason="EXHAUSTED_RETRIES",
                        last_error=delivery_result.error_message or f"HTTP {delivery_result.status_code}",
                    )
                    await self.redis.xack(STREAM_KEY, GROUP_NAME, stream_msg_id)

        finally:
            await self.idempotency_mgr.release_processing_lock(event.event_id)
