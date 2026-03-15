import argparse
import asyncio
import random
import time
import uuid
import httpx

REGIONS = ["cn-north", "cn-east", "eu-central", "us-west"]
METRICS = ["temperature", "voltage", "vibration", "pressure"]


def make_event(sensor_id: int) -> dict:
    return {
        "eventId": str(uuid.uuid4()),
        "tenantId": f"tenant-{sensor_id % 20}",
        "deviceId": f"device-{sensor_id}",
        "region": REGIONS[sensor_id % len(REGIONS)],
        "metric": random.choice(METRICS),
        "value": round(random.uniform(0.0, 110.0), 3),
        "timestampMs": int(time.time() * 1000),
    }


async def worker(client: httpx.AsyncClient, gateway_url: str, api_key: str, sensor_start: int, sensor_end: int, rps: int) -> None:
    interval = 1.0 / max(rps, 1)
    while True:
        sensor_id = random.randint(sensor_start, sensor_end)
        payload = make_event(sensor_id)
        try:
            await client.post(
                gateway_url,
                json=payload,
                headers={"X-API-Key": api_key},
                timeout=2.0,
            )
        except Exception:
            pass
        await asyncio.sleep(interval)


async def main(args: argparse.Namespace) -> None:
    sensor_per_worker = max(1, args.sensors // args.workers)
    async with httpx.AsyncClient() as client:
        tasks = []
        for i in range(args.workers):
            start = i * sensor_per_worker
            end = min(args.sensors - 1, (i + 1) * sensor_per_worker - 1)
            tasks.append(
                asyncio.create_task(
                    worker(client, args.gateway_url, args.api_key, start, end, args.rps // args.workers)
                )
            )
        await asyncio.gather(*tasks)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AutoPulse sensor traffic simulator")
    parser.add_argument("--gateway-url", required=True, help="Gateway ingestion endpoint")
    parser.add_argument("--api-key", default="dev-api-key", help="Gateway API key")
    parser.add_argument("--sensors", type=int, default=20000, help="Number of virtual sensors")
    parser.add_argument("--workers", type=int, default=40, help="Async worker count")
    parser.add_argument("--rps", type=int, default=4000, help="Total events per second target")
    parsed = parser.parse_args()
    asyncio.run(main(parsed))
