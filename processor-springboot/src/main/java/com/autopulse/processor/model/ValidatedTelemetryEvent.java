package com.autopulse.processor.model;

public record ValidatedTelemetryEvent(
        String eventId,
        String tenantId,
        String deviceId,
        String region,
        String metric,
        Double value,
        Long timestampMs,
        String shardId
) {}
