import hashlib
import hmac
import unittest
from app.circuit_breaker import CircuitBreakerRegistry
from app.dispatcher import WebhookDispatcher, is_safe_destination_url
from app.models import QueuedEvent

class TestDispatcher(unittest.TestCase):
    def test_ssrf_guard_blocks_internal_ips_and_invalid_schemes(self) -> None:
        for url in [
            "ftp://example.com/hook",
            "http://127.0.0.1:8080/hook",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.1/internal",
        ]:
            safe, _ = is_safe_destination_url(url)
            self.assertFalse(safe, f"Expected SSRF block for {url}")

    def test_outbound_signature_matches_sha256_timestamp_format(self) -> None:
        dispatcher = WebhookDispatcher(CircuitBreakerRegistry())
        event = QueuedEvent(
            event_id="evt-1",
            tenant_id="tenant-1",
            payload={"hello": "world"},
            received_at=1700000000000,
        )
        transformed = dispatcher.transform_payload(event)
        self.assertEqual(transformed["id"], "evt-1")
        self.assertEqual(transformed["attempt"], 1)

        body = b'{"ok":true}'
        secret = "outbound-secret"
        ts, sig = dispatcher.sign_outbound_payload(body, secret)
        expected = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
        self.assertEqual(sig, expected)

if __name__ == "__main__":
    unittest.main()
