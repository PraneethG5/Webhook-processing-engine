import unittest
from unittest.mock import AsyncMock, MagicMock

from app.idempotency import IdempotencyManager


class TestIdempotencyManager(unittest.IsolatedAsyncioTestCase):
    async def test_checks_event_id_even_without_client_idempotency_key(self) -> None:
        redis_mock = MagicMock()
        redis_mock.exists = AsyncMock(side_effect=lambda key: 1 if key == "idempotency:event_delivered:evt-99" else 0)
        mgr = IdempotencyManager(redis_mock)

        self.assertTrue(await mgr.is_already_delivered("tenant-1", None, event_id="evt-99"))
        self.assertFalse(await mgr.is_already_delivered("tenant-1", None, event_id="evt-100"))

    async def test_mark_delivered_sets_both_event_and_key_markers(self) -> None:
        pipe_mock = MagicMock()
        pipe_mock.execute = AsyncMock(return_value=[True, True])
        redis_mock = MagicMock()
        redis_mock.pipeline.return_value = pipe_mock
        mgr = IdempotencyManager(redis_mock)

        await mgr.mark_delivered("tenant-1", "key-abc", "evt-1", ttl_seconds=3600)
        calls = [c.args for c in pipe_mock.set.call_args_list]
        self.assertEqual(calls[0][:2], ("idempotency:event_delivered:evt-1", "1"))
        self.assertEqual(calls[1][:2], ("idempotency:delivered:tenant-1:key-abc", "evt-1"))
        pipe_mock.execute.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
