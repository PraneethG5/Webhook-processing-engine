import json
import unittest
from unittest.mock import AsyncMock, MagicMock

from app.models import QueuedEvent
from app.retry import DELAYED_RETRY_ZSET, STREAM_KEY, RetryManager

class TestRetryManager(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.fake_redis = MagicMock()
        self.fake_script = AsyncMock(return_value=1)
        self.fake_redis.register_script.return_value = self.fake_script
        self.fake_redis.zadd = AsyncMock(return_value=1)
        self.mgr = RetryManager(self.fake_redis, base_backoff_sec=2.0, max_backoff_sec=20.0)
    def test_backoff_bounds_and_jitter(self) -> None:
        for attempt, expected_max in [(1, 2.0), (2, 4.0), (3, 8.0), (5, 20.0)]:
            val = self.mgr.calculate_backoff_seconds(attempt)
            self.assertGreaterEqual(val, expected_max * 0.5)
            self.assertLessEqual(val, expected_max)

    async def test_schedule_retry_stores_payload_json_string(self) -> None:
        event = QueuedEvent(
            event_id="evt-1",
            tenant_id="tenant-1",
            idempotency_key="idem-1",
            payload={},
            received_at=1700000000000,
            max_retries=5,
            attempt_count=2,
        )
        delay = await self.mgr.schedule_retry(event)
        self.assertGreaterEqual(delay, 2.0)
        self.fake_redis.zadd.assert_awaited_once()
        zset_key, mapping = self.fake_redis.zadd.await_args.args
        self.assertEqual(zset_key, DELAYED_RETRY_ZSET)
        stored = json.loads(next(iter(mapping.keys())))
        self.assertEqual(stored["payload_json"], "{}")
        self.assertEqual(stored["attempt_count"], 2)

    async def test_process_due_retries_invokes_atomic_lua_move(self) -> None:
        moved = await self.mgr.process_due_retries(now=1234.5, limit=25)
        self.assertEqual(moved, 1)
        self.fake_script.assert_awaited_once_with(
            keys=[DELAYED_RETRY_ZSET, STREAM_KEY],
            args=[1234.5, 25],
        )

if __name__ == "__main__":
    unittest.main()
