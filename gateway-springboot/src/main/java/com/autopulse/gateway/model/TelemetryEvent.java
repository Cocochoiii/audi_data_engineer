package com.autopulse.gateway.model;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record TelemetryEvent(
        @NotBlank String eventId,
        @NotBlank String tenantId,
        @NotBlank String deviceId,
        @NotBlank String region,
        @NotBlank String metric,
        @NotNull Double value,
        @NotNull Long timestampMs
) {}
