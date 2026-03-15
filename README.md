# AutoPulse: Real-Time IoT Telemetry Ingestion Platform

AutoPulse is an industry-style, multi-service data platform for high-volume IoT telemetry ingestion and processing. It is designed to mirror production workloads similar to:

- 500+ GB/day ingestion targets
- 20K+ virtual sensors
- Kafka-first event pipeline
- Spring Boot + Flask microservices
- Sharding, load balancing, retries, and DLQ patterns
- SLO-driven observability and chaos readiness

## Architecture

Services:

- `gateway-springboot`: HTTP ingestion gateway, schema validation, Kafka producer
- `processor-springboot`: Kafka consumer for normalization, idempotency, retry + DLQ, shard routing
- `rules-flask`: Python analytics/rules microservice, generates alerts
- `sensor-simulator`: High-throughput virtual sensor generator
- `infra`: Local and Kubernetes deployment assets
- `observability`: Prometheus and Grafana configs
- `load-tests`: k6 scripts for load generation
- `docs`: ADRs, architecture notes, runbooks

Primary Kafka topics:

- `telemetry.raw`
- `telemetry.validated`
- `alerts`
- `deadletter`

## Tech Stack

- Java 21, Spring Boot 3 (gateway + processor)
- Python 3.11, Flask (rules engine + simulator)
- Apache Kafka + Kafka UI
- Redis for idempotency cache
- PostgreSQL metadata + ClickHouse hot-path storage (local scaffold)
- Prometheus + Grafana
- Docker Compose for local
- Kubernetes manifests + HPA baseline

## Quick Start (Local)

### 1) Start infra

```bash
docker compose -f infra/docker-compose.yml up -d
```

### 2) Run services

In separate terminals:

```bash
cd gateway-springboot && mvn spring-boot:run
cd processor-springboot && mvn spring-boot:run
cd rules-flask && python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt && python app.py
```

Or run containerized services:

```bash
docker compose -f infra/docker-compose.yml -f infra/docker-compose.apps.yml up --build -d
```

### 3) Generate sensor traffic

```bash
cd sensor-simulator
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python simulator.py --gateway-url http://localhost:8080/api/v1/telemetry --sensors 20000 --rps 4000
```

Manual ingestion check:

```bash
curl -X POST http://localhost:8080/api/v1/telemetry \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-api-key" \
  -d '{"eventId":"evt-1","tenantId":"tenant-1","deviceId":"device-1","region":"cn-north","metric":"temperature","value":42.2,"timestampMs":1710000000000}'
```

### 4) Observe metrics and dashboards

- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)
- Kafka UI: http://localhost:8088

## Production Engineering Features Included

- Schema validation at ingestion boundary
- API key auth + basic rate limiting
- Idempotency key handling
- Retry with backoff + DLQ routing
- Deterministic shard routing with rebalance utility
- Health and readiness endpoints
- Micrometer metrics + Prometheus scraping
- OpenTelemetry hooks ready to extend

## SLO Targets

- Availability: 99.9% per 30-day window
- Ingestion failure rate: <= 0.5%
- End-to-end p95 latency: <= 250ms
- Throughput: demonstrate 3x optimization improvement from baseline

## Recommended Validation Plan

1. Baseline run with single gateway + processor instance
2. Scale gateway and processor replicas; compare throughput and error rates
3. Inject Kafka or DB failures and validate retry/DLQ behavior
4. Measure p95/p99 latency at each load stage
5. Generate benchmark and postmortem-ready runbook artifacts

## Repository Layout

```text
gateway-springboot/
processor-springboot/
rules-flask/
sensor-simulator/
infra/
observability/
load-tests/
docs/
```

## Next Milestones

- Wire MQTT ingestion path to gateway
- Add Kafka Streams or Flink option for stateful processing
- Add canary deployment strategy and progressive delivery
- Add chaos test automation in CI/CD
