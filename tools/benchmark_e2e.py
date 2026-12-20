#!/usr/bin/env python3
"""End-to-end benchmark harness measuring gateway acceptance and worker delivery."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import time
import uuid
from typing import Any

import aiohttp

TENANTS = {
    "alpha": {
        "id": "11111111-1111-1111-1111-111111111111",
        "secret": "sec_inbound_alpha_9f8e7d",
    },
    "beta": {
        "id": "22222222-2222-2222-2222-222222222222",
        "secret": "sec_inbound_beta_4b5c6d",
    },
}


def _sign_payload(payload_bytes: bytes, secret: str) -> str:
    return hmac.new(secret.encode("utf-8"), payload_bytes, hashlib.sha256).hexdigest()


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, int(len(sorted_values) * pct))
    return round(sorted_values[idx], 2)


async def _send_one(
    session: aiohttp.ClientSession,
    gateway_url: str,
    tenant: dict[str, str],
    trigger_fail: bool,
    use_idempotency_key: bool,
) -> dict[str, Any]:
    event_key = str(uuid.uuid4()) if use_idempotency_key else None
    sent_ms = int(time.time() * 1000)
    payload = {
        "event": "order.payment_completed",
        "order_id": str(uuid.uuid4()),
        "amount": 99.50,
        "currency": "USD",
        "bench_sent_ms": sent_ms,
        "trigger_fail": trigger_fail,
    }
    payload_bytes = json.dumps(payload).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "X-Tenant-ID": tenant["id"],
        "X-Signature-SHA256": _sign_payload(payload_bytes, tenant["secret"]),
        "X-Event-Type": "order.completed",
    }
    if event_key:
        headers["X-Idempotency-Key"] = event_key

    t0 = time.perf_counter()
    try:
        async with session.post(f"{gateway_url}/v1/webhooks", data=payload_bytes, headers=headers) as resp:
            latency_ms = (time.perf_counter() - t0) * 1000.0
            body_text = await resp.text()
            return {"status": resp.status, "latency_ms": latency_ms, "body": body_text}
    except Exception as exc:
        return {"status": 0, "latency_ms": (time.perf_counter() - t0) * 1000.0, "error": str(exc)}


async def run_e2e_benchmark(
    gateway_url: str,
    mock_url: str,
    total_requests: int,
    concurrency: int,
    tenant: dict[str, str],
    trigger_fail: bool,
    pace_rps: float,
    wait_timeout: float,
    use_idempotency_key: bool,
    out_path: str | None,
) -> dict[str, Any]:
    """Reset mock stats, fire signed webhooks, wait for worker drain, and report metrics."""
    conn = aiohttp.TCPConnector(limit=max(concurrency, 10), limit_per_host=max(concurrency, 10))
    async with aiohttp.ClientSession(connector=conn) as session:
        async with session.post(f"{mock_url}/reset") as resp:
            resp.raise_for_status()

        queue: asyncio.Queue[int] = asyncio.Queue()
        for idx in range(total_requests):
            queue.put_nowait(idx)

        results: list[dict[str, Any]] = []
        min_interval = (1.0 / pace_rps) if pace_rps > 0 else 0.0
        rate_lock = asyncio.Lock()
        next_allowed = time.perf_counter()

        async def worker() -> None:
            nonlocal next_allowed
            while True:
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                if min_interval > 0:
                    async with rate_lock:
                        now = time.perf_counter()
                        delay = max(0.0, next_allowed - now)
                        next_allowed = max(now, next_allowed) + min_interval
                    if delay > 0:
                        await asyncio.sleep(delay)

                res = await _send_one(session, gateway_url, tenant, trigger_fail, use_idempotency_key)
                results.append(res)
                queue.task_done()

        t_start = time.perf_counter()
        tasks = [asyncio.create_task(worker()) for _ in range(concurrency)]
        await asyncio.gather(*tasks)
        ingest_secs = time.perf_counter() - t_start

        status_counts: dict[str, int] = {}
        latencies: list[float] = []
        accepted = 0
        for item in results:
            code = str(item["status"])
            status_counts[code] = status_counts.get(code, 0) + 1
            latencies.append(item["latency_ms"])
            if item["status"] == 202:
                accepted += 1

        latencies.sort()

        # Poll mock destination until all accepted events land or wait_timeout expires
        target_deliveries = accepted
        deadline = time.perf_counter() + wait_timeout
        mock_stats: dict[str, Any] = {}
        stable_polls = 0
        last_seen = -1

        while time.perf_counter() < deadline:
            async with session.get(f"{mock_url}/stats") as sresp:
                mock_stats = await sresp.json()
            completed = mock_stats.get("unique_events", 0) + (
                mock_stats.get("simulated_failures", 0) if trigger_fail else 0
            )
            if not trigger_fail and mock_stats.get("unique_events", 0) >= target_deliveries:
                break
            if completed == last_seen:
                stable_polls += 1
            else:
                stable_polls = 0
                last_seen = completed
            if trigger_fail and stable_polls >= 10:
                break
            await asyncio.sleep(0.25)

        total_e2e_secs = time.perf_counter() - t_start

    report = {
        "config": {
            "gateway_url": gateway_url,
            "mock_url": mock_url,
            "total_requests": total_requests,
            "concurrency": concurrency,
            "tenant_id": tenant["id"],
            "pace_rps": pace_rps,
            "trigger_fail": trigger_fail,
        },
        "gateway": {
            "duration_secs": round(ingest_secs, 3),
            "throughput_rps": round(len(results) / ingest_secs, 2) if ingest_secs > 0 else 0.0,
            "accepted_202": accepted,
            "status_counts": status_counts,
            "latency_ms": {
                "p50": _percentile(latencies, 0.50),
                "p95": _percentile(latencies, 0.95),
                "p99": _percentile(latencies, 0.99),
                "max": round(latencies[-1], 2) if latencies else 0.0,
            },
        },
        "delivery": mock_stats,
        "total_drain_secs": round(total_e2e_secs, 3),
    }

    print(json.dumps(report, indent=2))
    if out_path:
        with open(out_path, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="End-to-end webhook benchmark runner")
    parser.add_argument("--url", default="http://localhost:8080", help="Gateway base URL")
    parser.add_argument("--mock-url", default="http://localhost:9000", help="Mock destination base URL")
    parser.add_argument("-n", "--total", type=int, default=100, help="Total webhook requests")
    parser.add_argument("-c", "--concurrency", type=int, default=20, help="Concurrent HTTP clients")
    parser.add_argument("--tenant", choices=["alpha", "beta"], default="alpha")
    parser.add_argument("--pace-rps", type=float, default=0.0, help="Optional client pacing in req/s (0=unpaced)")
    parser.add_argument("--wait-timeout", type=float, default=120.0, help="Seconds to wait for worker drain")
    parser.add_argument("--fail", action="store_true", help="Trigger simulated 500s downstream")
    parser.add_argument("--no-idempotency-key", action="store_true", help="Omit X-Idempotency-Key header")
    parser.add_argument("--out", default=None, help="Optional path to save JSON report")
    args = parser.parse_args()

    asyncio.run(
        run_e2e_benchmark(
            gateway_url=args.url,
            mock_url=args.mock_url,
            total_requests=args.total,
            concurrency=args.concurrency,
            tenant=TENANTS[args.tenant],
            trigger_fail=args.fail,
            pace_rps=args.pace_rps,
            wait_timeout=args.wait_timeout,
            use_idempotency_key=not args.no_idempotency_key,
            out_path=args.out,
        )
    )


if __name__ == "__main__":
    main()
