import time
import unittest

from app.circuit_breaker import HostCircuitBreaker

class TestHostCircuitBreaker(unittest.TestCase):
    def test_opens_after_threshold_and_allows_single_half_open_probe(self) -> None:
        cb = HostCircuitBreaker(failure_threshold=2, recovery_timeout=0.05)
        self.assertTrue(cb.can_attempt())
        cb.record_failure()
        self.assertEqual(cb.state, HostCircuitBreaker.STATE_CLOSED)

        cb.record_failure()
        self.assertEqual(cb.state, HostCircuitBreaker.STATE_OPEN)
        self.assertFalse(cb.can_attempt())

        time.sleep(0.06)
        # First call transitions OPEN -> HALF_OPEN and claims the single probe slot
        self.assertTrue(cb.can_attempt())
        self.assertEqual(cb.state, HostCircuitBreaker.STATE_HALF_OPEN)
        # Concurrent second call must be blocked until probe settles
        self.assertFalse(cb.can_attempt())

        cb.record_success()
        self.assertEqual(cb.state, HostCircuitBreaker.STATE_CLOSED)
        self.assertTrue(cb.can_attempt())

    def test_half_open_client_error_releases_probe_and_closes(self) -> None:
        cb = HostCircuitBreaker(failure_threshold=1, recovery_timeout=0.01)
        cb.record_failure()
        self.assertEqual(cb.state, HostCircuitBreaker.STATE_OPEN)

        time.sleep(0.02)
        self.assertTrue(cb.can_attempt())
        self.assertFalse(cb.can_attempt())

        # A 400/404 proves the destination host is alive
        cb.record_client_error()
        self.assertEqual(cb.state, HostCircuitBreaker.STATE_CLOSED)
        self.assertTrue(cb.can_attempt())


if __name__ == "__main__":
    unittest.main()
