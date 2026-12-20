import http from "k6/http";
import crypto from "k6/crypto";
import { check } from "k6";
import { Counter } from "k6/metrics";

const GATEWAY_URL = __ENV.GATEWAY_URL || "http://gateway:8080";
const TENANT_ID = __ENV.TENANT_ID || "11111111-1111-1111-1111-111111111111";
const INBOUND_SECRET = __ENV.INBOUND_SECRET || "sec_inbound_alpha_9f8e7d";
const TOTAL_ITERATIONS = Number(__ENV.TOTAL_EVENTS || 1000);
const VUS = Number(__ENV.VUS || 25);

export const acceptedCounter = new Counter("gateway_accepted_202");
export const rateLimitedCounter = new Counter("gateway_rate_limited_429");

export const options = {
  scenarios: {
    ingest_burst: {
      executor: "shared-iterations",
      vus: VUS,
      iterations: TOTAL_ITERATIONS,
      maxDuration: "5m",
    },
  },
};

export default function () {
  const id = `${__VU}-${__ITER}-${Date.now()}`;
  const payload = JSON.stringify({
    event: "order.payment_completed",
    order_id: id,
    amount: 49.99,
    bench_sent_ms: Date.now(),
  });
  const sig = crypto.hmac("sha256", INBOUND_SECRET, payload, "hex");

  const res = http.post(`${GATEWAY_URL}/v1/webhooks`, payload, {
    headers: {
      "Content-Type": "application/json",
      "X-Tenant-ID": TENANT_ID,
      "X-Signature-SHA256": sig,
      "X-Event-Type": "order.completed",
      "X-Idempotency-Key": `k6-${id}`,
    },
  });

  if (res.status === 202) acceptedCounter.add(1);
  if (res.status === 429) rateLimitedCounter.add(1);

  check(res, {
    "status is 202 or 429": (r) => r.status === 202 || r.status === 429,
  });
}
