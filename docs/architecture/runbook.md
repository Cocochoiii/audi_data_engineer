# AutoPulse Operational Runbook

## SLOs
- Availability: 99.9%
- Ingestion error rate: < 0.5%
- p95 latency: < 250ms

## Common Incident Playbooks

### 1) Kafka degraded or unavailable
1. Confirm broker health in Kafka UI and container logs.
2. Verify gateway producer errors and processor consumer lag.
3. Scale broker resources or recover broker node.
4. Re-run DLQ replay once stabilized.

### 2) Spike in ingestion failures
1. Check gateway `autopulse_gateway_throttled_total`.
2. Verify API clients respect rate limits and retry policy.
3. Increase gateway replicas and adjust load balancer upstreams.

### 3) Processor deadletter surge
1. Inspect `deadletter` topic payload patterns.
2. Identify schema violations or malformed producer clients.
3. Patch validation logic and replay corrected events.

## DLQ Replay Procedure
1. Export events from `deadletter` topic.
2. Apply schema correction if needed.
3. Re-publish to `telemetry.raw` with replay tag.
4. Validate processor and rules metrics return to baseline.
