import hmac
import hashlib
import ipaddress
import os
import socket
import time
import json
import logging
from typing import Dict, Any, Tuple
from urllib.parse import urlparse
import aiohttp
from .models import TenantConfig, QueuedEvent, DeliveryResult
from .circuit_breaker import CircuitBreakerRegistry, CircuitBreakerOpenException

logger = logging.getLogger(__name__)

ALLOW_PRIVATE_DESTINATIONS = os.getenv("ALLOW_PRIVATE_DESTINATIONS", "false").lower() == "true"

def is_safe_destination_url(url: str) -> Tuple[bool, str]:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return False, "invalid destination URL scheme or host"

    if ALLOW_PRIVATE_DESTINATIONS:
        return True, ""

    try:
        addr_info = socket.getaddrinfo(parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))
    except socket.gaierror:
        return False, f"unable to resolve destination host: {parsed.hostname}"

    for _, _, _, _, sockaddr in addr_info:
        ip = ipaddress.ip_address(sockaddr[0])
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast:
            return False, f"blocked non-public destination IP: {ip}"

    return True, ""

class WebhookDispatcher:
    def __init__(self, circuit_breakers: CircuitBreakerRegistry):
        self.circuit_breakers = circuit_breakers
        self.session: aiohttp.ClientSession | None = None

    async def init_session(self):
        timeout = aiohttp.ClientTimeout(total=8, connect=3)
        self.session = aiohttp.ClientSession(timeout=timeout)

    async def close(self):
        if self.session and not self.session.closed:
            await self.session.close()

    def transform_payload(self, event: QueuedEvent) -> Dict[str, Any]:
        return {
            "id": event.event_id,
            "type": event.event_type,
            "created_at": event.received_at,
            "data": event.payload,
            "attempt": event.attempt_count + 1
        }

    def sign_outbound_payload(self, body_bytes: bytes, secret: str) -> Tuple[str, str]:
        timestamp = str(int(time.time()))
        message_to_sign = f"{timestamp}.".encode("utf-8") + body_bytes
        signature = hmac.new(
            secret.encode("utf-8"),
            message_to_sign,
            hashlib.sha256
        ).hexdigest()
        return timestamp, signature

    async def dispatch(self, tenant: TenantConfig, event: QueuedEvent) -> Tuple[DeliveryResult, Dict[str, str]]:
        assert self.session is not None

        safe, reason = is_safe_destination_url(tenant.destination_url)
        if not safe:
            logger.warning(f"ssrf guard blocked event {event.event_id}: {reason}")
            return DeliveryResult(
                success=False,
                status_code=400,
                error_message=reason,
                latency_ms=0
            ), {}

        breaker = self.circuit_breakers.get_breaker(tenant.destination_url)

        if not breaker.can_attempt():
            msg = f"circuit breaker open for {tenant.destination_url}"
            logger.warning(msg)
            return DeliveryResult(
                success=False,
                status_code=503,
                error_message=msg,
                latency_ms=0
            ), {}

        transformed = self.transform_payload(event)
        body_bytes = json.dumps(transformed).encode("utf-8")
        timestamp, signature = self.sign_outbound_payload(body_bytes, tenant.outbound_secret)

        headers = {
            "Content-Type": "application/json",
            "User-Agent": "webhook-dispatcher/1.0",
            "X-Event-ID": event.event_id,
            "X-Tenant-ID": tenant.id,
            "X-Timestamp": timestamp,
            "X-Signature-SHA256": f"t={timestamp},v1={signature}",
            "X-Delivery-Attempt": str(event.attempt_count + 1)
        }
        if event.idempotency_key:
            headers["X-Idempotency-Key"] = event.idempotency_key

        start_time = time.time()
        try:
            async with self.session.post(tenant.destination_url, data=body_bytes, headers=headers, allow_redirects=False) as resp:
                latency_ms = int((time.time() - start_time) * 1000)
                resp_text = await resp.text()
                success = 200 <= resp.status < 300

                if success:
                    breaker.record_success()
                    return DeliveryResult(
                        success=True,
                        status_code=resp.status,
                        response_body=resp_text[:500],
                        latency_ms=latency_ms
                    ), headers
                else:
                    if resp.status >= 500 or resp.status == 429:
                        breaker.record_failure()
                    else:
                        breaker.record_client_error()
                    return DeliveryResult(
                        success=False,
                        status_code=resp.status,
                        response_body=resp_text[:500],
                        error_message=f"HTTP {resp.status}",
                        latency_ms=latency_ms
                    ), headers

        except Exception as e:
            latency_ms = int((time.time() - start_time) * 1000)
            breaker.record_failure()
            logger.error(f"failed delivering event {event.event_id} to {tenant.destination_url}: {e}")
            return DeliveryResult(
                success=False,
                error_message=str(e),
                latency_ms=latency_ms
            ), headers
