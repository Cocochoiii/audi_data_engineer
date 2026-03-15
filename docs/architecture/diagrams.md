# Architecture Diagram

```mermaid
flowchart LR
    sim[Sensor Simulator 20K devices] --> gw[Gateway Spring Boot]
    gw --> raw[(Kafka: telemetry.raw)]
    raw --> proc[Processor Spring Boot]
    proc --> valid[(Kafka: telemetry.validated)]
    proc --> dlq[(Kafka: deadletter)]
    valid --> rules[Rules Engine Flask]
    rules --> alerts[(Kafka: alerts)]

    proc --> redis[(Redis Idempotency)]
    proc --> shard[Shard Router]
    shard --> hot[(ClickHouse/Timescale Hot Path)]
    shard --> meta[(PostgreSQL Metadata)]

    gw --> prom[Prometheus]
    proc --> prom
    rules --> prom
    prom --> graf[Grafana]
```

# Ingestion Sequence

```mermaid
sequenceDiagram
    participant Device
    participant Gateway
    participant KafkaRaw as Kafka telemetry.raw
    participant Processor
    participant KafkaValid as Kafka telemetry.validated
    participant Rules
    participant Alerts as Kafka alerts

    Device->>Gateway: POST telemetry (X-API-Key)
    Gateway->>KafkaRaw: publish raw event
    KafkaRaw->>Processor: consume event
    Processor->>Processor: idempotency + validation + shard route
    Processor->>KafkaValid: publish validated event
    KafkaValid->>Rules: consume event
    Rules->>Alerts: publish alert if threshold exceeded
```
