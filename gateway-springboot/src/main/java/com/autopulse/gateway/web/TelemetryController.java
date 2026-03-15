package com.autopulse.gateway.web;

import com.autopulse.gateway.model.TelemetryEvent;
import com.autopulse.gateway.service.KafkaPublishService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@RestController
@RequestMapping("/api/v1/telemetry")
public class TelemetryController {
    private final KafkaPublishService kafkaPublishService;
    private final AtomicInteger minuteCounter = new AtomicInteger(0);
    private final AtomicLong minuteEpoch = new AtomicLong(0L);
    private final int maxRpm;
    private final Counter throttledCounter;

    public TelemetryController(
            KafkaPublishService kafkaPublishService,
            MeterRegistry meterRegistry,
            @org.springframework.beans.factory.annotation.Value("${autopulse.ingestion.max-rpm}") int maxRpm
    ) {
        this.kafkaPublishService = kafkaPublishService;
        this.maxRpm = maxRpm;
        this.throttledCounter = meterRegistry.counter("autopulse_gateway_throttled_total");
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> ingest(@Valid @RequestBody TelemetryEvent event) {
        long currentMinute = Instant.now().getEpochSecond() / 60;
        rolloverWindow(currentMinute);

        if (minuteCounter.incrementAndGet() > maxRpm) {
            throttledCounter.increment();
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                    .body(Map.of("status", "throttled", "message", "Rate limit exceeded"));
        }

        kafkaPublishService.publish(event);
        return ResponseEntity.accepted().body(Map.of("status", "queued", "eventId", event.eventId()));
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "ok");
    }

    private void rolloverWindow(long currentMinute) {
        long previousMinute = minuteEpoch.get();
        if (previousMinute != currentMinute && minuteEpoch.compareAndSet(previousMinute, currentMinute)) {
            minuteCounter.set(0);
        }
    }
}
