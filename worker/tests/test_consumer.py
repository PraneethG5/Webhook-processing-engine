import asyncio
import json
import time
import unittest
from unittest.mock import AsyncMock, MagicMock
from app.consumer import GROUP_NAME, STREAM_KEY, StreamConsumer
from app.models import DeliveryResult, TenantConfig

class TestStreamConsumer(unittest.IsolatedAsyncioTestCase):
    def _build_consumer(self, dispatcher_dispatch, db_delivered=False, max_concurrency=10):
        redis_mock = MagicMock()
        redis_mock.xgroup_create = AsyncMock()
        redis_mock.xack = AsyncMock()
        redis_mock.xautoclaim = AsyncMock(return_value=(b"0-0", [], []))
        db_mock = MagicMock()
        db_mock.is_event_delivered = AsyncMock(return_value=db_delivered)
        db_mock.get_tenant = AsyncMock(
            return_value=TenantConfig(
                id="t1",
                name="Alpha",
                inbound_secret="in",
                outbound_secret="out",
                destination_url="https://example.com/hook",
                rate_limit_per_second=100,
                burst_limit=200,
            )
        )
        db_mock.record_delivery_attempt = AsyncMock()
        db_mock.update_event_status = AsyncMock()

        dispatcher_mock = MagicMock()
        dispatcher_mock.dispatch = AsyncMock(side_effect=dispatcher_dispatch)
        retry_mock = MagicMock()
        retry_mock.schedule_retry = AsyncMock(return_value=1.0)

        dlq_mock = MagicMock()
        dlq_mock.route_to_dlq = AsyncMock()

        idem_mock = MagicMock()
        idem_mock.is_already_delivered = AsyncMock(return_value=False)
        idem_mock.acquire_processing_lock = AsyncMock(return_value=True)
        idem_mock.release_processing_lock = AsyncMock()
        idem_mock.mark_delivered = AsyncMock()
        consumer = StreamConsumer(
            redis_client=redis_mock,
            db=db_mock,
            dispatcher=dispatcher_mock,
            retry_mgr=retry_mock,
            dlq_mgr=dlq_mock,
            idempotency_mgr=idem_mock,
            consumer_name="test-worker",
            max_concurrency=max_concurrency,
        )
        return consumer, redis_mock, db_mock, dispatcher_mock, idem_mock
    async def test_skips_dispatch_when_db_already_delivered(self) -> None:
        dispatch = AsyncMock()
        consumer, redis_mock, _, dispatcher_mock, idem_mock = self._build_consumer(
            dispatch, db_delivered=True
        )
        raw = {
            b"event_id": b"evt-dup",
            b"tenant_id": b"t1",
            b"payload": b'{"ok":true}',
            b"received_at": b"1700000000000",
        }
        await consumer.process_message(b"1-0", raw)

        dispatcher_mock.dispatch.assert_not_awaited()
        idem_mock.mark_delivered.assert_awaited_once()
        redis_mock.xack.assert_awaited_once_with(STREAM_KEY, GROUP_NAME, "1-0")
    async def test_processes_batch_concurrently_and_drains_on_stop(self) -> None:
        active = 0
        max_seen = 0
        all_five_concurrent = asyncio.Event()

        async def slow_dispatch(_tenant, _event):
            nonlocal active, max_seen
            active += 1
            max_seen = max(max_seen, active)
            if active == 5:
                all_five_concurrent.set()
            await asyncio.wait_for(all_five_concurrent.wait(), timeout=2.0)
            await asyncio.sleep(0.05)
            active -= 1
            return DeliveryResult(success=True, status_code=200, latency_ms=50), {"X-Test": "1"}

        consumer, redis_mock, _, _, _ = self._build_consumer(slow_dispatch, max_concurrency=5)
        entries = [
            (
                b"webhooks:stream",
                [
                    (
                        f"1-{idx}".encode(),
                        {
                            b"event_id": f"evt-{idx}".encode(),
                            b"tenant_id": b"t1",
                            b"payload": json.dumps({"i": idx}).encode(),
                            b"received_at": b"1700000000000",
                        },
                    )
                    for idx in range(5)
                ],
            )
        ]
        async def fake_xreadgroup(*_args, **_kwargs):
            if entries:
                return [entries.pop(0)]
            await asyncio.sleep(0.02)
            return []

        redis_mock.xreadgroup = AsyncMock(side_effect=fake_xreadgroup)

        runner = asyncio.create_task(consumer.start())
        await asyncio.wait_for(all_five_concurrent.wait(), timeout=2.0)
        # Verify stop() drains all 5 active in-flight deliveries before returning
        await consumer.stop(drain_timeout=5.0)
        await runner
        self.assertEqual(max_seen, 5)
        self.assertEqual(redis_mock.xack.await_count, 5)

if __name__ == "__main__":
    unittest.main()
