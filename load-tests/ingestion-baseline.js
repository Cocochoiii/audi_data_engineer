import http from "k6/http";
import { check, sleep } from "k6";

export const options = {
  scenarios: {
    ingestion_load: {
      executor: "ramping-vus",
      startVUs: 10,
      stages: [
        { duration: "1m", target: 100 },
        { duration: "3m", target: 300 },
        { duration: "1m", target: 0 }
      ]
    }
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<250", "p(99)<500"]
  }
};

function makePayload() {
  const id = Math.floor(Math.random() * 20000);
  const eventId = `${Date.now()}-${id}-${Math.floor(Math.random() * 1e9)}`;
  return JSON.stringify({
    eventId,
    tenantId: `tenant-${id % 20}`,
    deviceId: `device-${id}`,
    region: "cn-north",
    metric: "temperature",
    value: Math.random() * 110,
    timestampMs: Date.now()
  });
}

export default function () {
  const res = http.post("http://localhost:8080/api/v1/telemetry", makePayload(), {
    headers: {
      "Content-Type": "application/json",
      "X-API-Key": "dev-api-key"
    }
  });
  check(res, {
    "status accepted": (r) => r.status === 202
  });
  sleep(0.1);
}
