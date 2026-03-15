# ADR-001: Core Platform Decisions

## Status
Accepted

## Context
The platform must ingest high-volume telemetry from distributed IoT devices while maintaining reliability and operability under burst traffic and partial failures.

## Decision
- Use Kafka as the event backbone for decoupled producers/consumers.
- Use Spring Boot for gateway and processor due to JVM throughput and mature ecosystem.
- Use Flask for lightweight, rapidly-evolving rules engine and analytics logic.
- Use deterministic hash sharding by tenant/device/region to enable horizontal scale.
- Use Redis for idempotency key cache to reduce duplicate event processing.
- Use Prometheus + Grafana as first-line observability stack.

## Consequences
- Better elasticity and fault isolation across services.
- Operational overhead increases due to multi-stack platform.
- Event contracts must be versioned and enforced to prevent schema drift.
