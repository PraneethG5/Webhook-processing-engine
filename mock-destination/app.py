from collections import deque
import asyncio
import hashlib
import hmac
import json
import logging
import time
from typing import Any

from aiohttp import web

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("mock-receiver")

routes = web.RouteTableDef()

TENANT_SECRETS = {
    "11111111-1111-1111-1111-111111111111": "sec_outbound_alpha_1a2b3c",
    "22222222-2222-2222-2222-222222222222": "sec_outbound_beta_7e8f9a",
}


def _percentile(sorted_values: list[float], pct: float) -> float:
    """Return nearest-rank percentile from a non-empty sorted list."""
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, int(len(sorted_values) * pct))
    return round(sorted_values[idx], 2)


class DeliveryStats:
    """Tracks exact webhook delivery counts, duplicates, and end-to-end latencies."""

    def __init__(self, recent_limit: int = 100) -> None:
        self.recent_deliveries: deque[dict[str, Any]] = deque(maxlen=recent_limit)
        self.reset()

    def reset(self) -> None:
        """Clear all recorded benchmark counters and delivery samples."""
        self.recent_deliveries.clear()
        self.total_requests = 0
        self.success_deliveries = 0
        self.simulated_failures = 0
        self.valid_signatures = 0
        self.invalid_signatures = 0
        self.event_counts: dict[str, int] = {}
        self.gateway_e2e_ms: list[float] = []
        self.client_e2e_ms: list[float] = []
        self.first_received_ts: float | None = None
        self.last_received_ts: float | None = None

    def record_request(
        self,
        event_id: str,
        sig_valid: bool,
        failed: bool,
        now_sec: float,
        gateway_latency_ms: float | None,
        client_latency_ms: float | None,
        delivery_record: dict[str, Any] | None = None,
    ) -> None:
        """Update counters for an inbound delivery attempt."""
        self.total_requests += 1
        if sig_valid:
            self.valid_signatures += 1
        else:
            self.invalid_signatures += 1

        if self.first_received_ts is None:
            self.first_received_ts = now_sec
        self.last_received_ts = now_sec

        if failed:
            self.simulated_failures += 1
            return

        self.success_deliveries += 1
        if event_id:
            self.event_counts[event_id] = self.event_counts.get(event_id, 0) + 1
        if gateway_latency_ms is not None and gateway_latency_ms >= 0:
            self.gateway_e2e_ms.append(gateway_latency_ms)
        if client_latency_ms is not None and client_latency_ms >= 0:
            self.client_e2e_ms.append(client_latency_ms)
        if delivery_record is not None:
            self.recent_deliveries.append(delivery_record)

    def summary(self) -> dict[str, Any]:
        """Return aggregated delivery, duplicate, and latency statistics."""
        duplicate_ids = {k: v for k, v in self.event_counts.items() if v > 1}
        duplicate_deliveries = sum(v - 1 for v in duplicate_ids.values())
        elapsed = (
            (self.last_received_ts - self.first_received_ts)
            if self.first_received_ts is not None and self.last_received_ts is not None
            else 0.0
        )

        def _summarize_latencies(values: list[float]) -> dict[str, float | int]:
            if not values:
                return {"count": 0, "min": 0.0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "mean": 0.0}
            ordered = sorted(values)
            return {
                "count": len(ordered),
                "min": round(ordered[0], 2),
                "p50": _percentile(ordered, 0.50),
                "p95": _percentile(ordered, 0.95),
                "p99": _percentile(ordered, 0.99),
                "max": round(ordered[-1], 2),
                "mean": round(sum(ordered) / len(ordered), 2),
            }

        return {
            "total_requests": self.total_requests,
            "success_deliveries": self.success_deliveries,
            "simulated_failures": self.simulated_failures,
            "unique_events": len(self.event_counts),
            "duplicate_deliveries": duplicate_deliveries,
            "duplicate_event_ids_sample": list(duplicate_ids.items())[:20],
            "valid_signatures": self.valid_signatures,
            "invalid_signatures": self.invalid_signatures,
            "delivery_window_secs": round(elapsed, 3),
            "effective_delivery_rps": round(self.success_deliveries / elapsed, 2) if elapsed > 0 else 0.0,
            "gateway_to_delivery_ms": _summarize_latencies(self.gateway_e2e_ms),
            "client_to_delivery_ms": _summarize_latencies(self.client_e2e_ms),
        }


stats = DeliveryStats()


def _verify_signature(body_bytes: bytes, secret: str | None, sig_header: str | None) -> bool:
    if not secret or not sig_header:
        return False
    try:
        parts = dict(item.split("=", 1) for item in sig_header.split(","))
        expected_msg = f"{parts.get('t')}.".encode("utf-8") + body_bytes
        expected_sig = hmac.new(secret.encode("utf-8"), expected_msg, hashlib.sha256).hexdigest()
        return hmac.compare_digest(parts.get("v1", ""), expected_sig)
    except Exception as exc:
        logger.warning("signature parse error: %s", exc)
        return False


def _extract_e2e_latencies(body_bytes: bytes, now_ms: float) -> tuple[float | None, float | None]:
    """Compute gateway-to-delivery and client-to-delivery latencies from outbound payload."""
    try:
        parsed = json.loads(body_bytes.decode("utf-8"))
    except Exception:
        return None, None

    created_at = parsed.get("created_at")
    gw_ms = (now_ms - float(created_at)) if isinstance(created_at, (int, float)) and created_at > 0 else None

    data = parsed.get("data")
    client_ms = None
    if isinstance(data, dict) and isinstance(data.get("bench_sent_ms"), (int, float)):
        client_ms = now_ms - float(data["bench_sent_ms"])
    return gw_ms, client_ms


@routes.post("/webhook")
async def handle_webhook(request: web.Request) -> web.Response:
    body_bytes = await request.read()
    headers = request.headers

    event_id = headers.get("X-Event-ID", "")
    tenant_id = headers.get("X-Tenant-ID", "")
    timestamp_header = headers.get("X-Timestamp")
    sig_header = headers.get("X-Signature-SHA256")
    attempt = headers.get("X-Delivery-Attempt", "1")

    sig_valid = bool(timestamp_header) and _verify_signature(
        body_bytes, TENANT_SECRETS.get(tenant_id), sig_header
    )
    logger.info("event=%s tenant=%s attempt=%s verified=%s", event_id, tenant_id, attempt, sig_valid)

    now_sec = time.time()
    query = request.query
    should_fail = (
        query.get("fail") == "true"
        or b'"trigger_fail": true' in body_bytes
        or b'"trigger_fail":true' in body_bytes
    )
    if should_fail:
        stats.record_request(event_id, sig_valid, True, now_sec, None, None)
        return web.json_response({"error": "simulated endpoint failure"}, status=500)

    if "delay" in query:
        await asyncio.sleep(min(float(query["delay"]), 10.0))
        now_sec = time.time()

    gw_ms, client_ms = _extract_e2e_latencies(body_bytes, now_sec * 1000.0)
    record = {
        "event_id": event_id,
        "tenant_id": tenant_id,
        "attempt": attempt,
        "signature_valid": sig_valid,
        "received_at": now_sec,
        "payload": body_bytes.decode("utf-8", errors="replace")[:300],
    }
    stats.record_request(event_id, sig_valid, False, now_sec, gw_ms, client_ms, record)

    return web.json_response(
        {"status": "ok", "event_id": event_id, "signature_valid": sig_valid},
        status=200,
    )


@routes.get("/deliveries")
async def get_deliveries(request: web.Request) -> web.Response:
    return web.json_response(
        {
            "count": len(stats.recent_deliveries),
            "total_success_deliveries": stats.success_deliveries,
            "deliveries": list(reversed(stats.recent_deliveries)),
        }
    )


@routes.get("/stats")
async def get_stats(request: web.Request) -> web.Response:
    return web.json_response(stats.summary())


@routes.post("/reset")
async def reset_stats(request: web.Request) -> web.Response:
    stats.reset()
    return web.json_response({"status": "reset"})


@routes.get("/healthz")
async def health(request: web.Request) -> web.Response:
    return web.json_response({"status": "ok"})


app = web.Application()
app.add_routes(routes)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=9000)
