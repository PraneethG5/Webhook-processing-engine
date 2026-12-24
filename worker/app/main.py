import asyncio
import logging
import os
import signal
import sys
import redis.asyncio as aioredis
from prometheus_client import start_http_server
from .circuit_breaker import CircuitBreakerRegistry
from .consumer import StreamConsumer
from .db.database import Database
from .dispatcher import WebhookDispatcher
from .dlq import DeadLetterQueueManager
from .idempotency import IdempotencyManager
from .retry import RetryManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
)
logger = logging.getLogger("worker")

async def main() -> None:
    redis_addr = os.getenv("REDIS_ADDR", "redis:6379")
    redis_password = os.getenv("REDIS_PASSWORD", None)
    db_url = os.getenv("DATABASE_URL", "postgres://postgres:postgres@postgres:5432/webhooks?sslmode=disable")
    metrics_port = int(os.getenv("METRICS_PORT", "9100"))

    try:
        start_http_server(metrics_port)
    except Exception as exc:
        logger.warning("metrics server failed on %s: %s", metrics_port, exc)

    redis_client = aioredis.from_url(
        f"redis://{redis_addr}",
        password=redis_password,
        decode_responses=False,
    )
    await redis_client.ping()

    db = Database(db_url)
    await db.connect()

    circuit_breakers = CircuitBreakerRegistry()
    dispatcher = WebhookDispatcher(circuit_breakers)
    await dispatcher.init_session()

    retry_mgr = RetryManager(redis_client)
    idempotency_mgr = IdempotencyManager(redis_client)
    dlq_mgr = DeadLetterQueueManager(redis_client, db, idempotency_mgr=idempotency_mgr)

    consumer = StreamConsumer(
        redis_client=redis_client,
        db=db,
        dispatcher=dispatcher,
        retry_mgr=retry_mgr,
        dlq_mgr=dlq_mgr,
        idempotency_mgr=idempotency_mgr,
    )
    retry_task = asyncio.create_task(retry_mgr.start_retry_scheduler(), name="retry_scheduler")
    consumer_task = asyncio.create_task(consumer.start(), name="stream_consumer")

    stop_event = asyncio.Event()

    def handle_signal() -> None:
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, handle_signal)
        except NotImplementedError:
            pass
    await stop_event.wait()
    logger.info("Shutdown signal received; draining active deliveries...")

    await consumer.stop(drain_timeout=15.0)
    await consumer_task

    retry_task.cancel()
    await asyncio.gather(retry_task, return_exceptions=True)

    await dispatcher.close()
    await db.close()
    await redis_client.aclose()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
