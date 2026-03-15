package com.autopulse.processor.service;

import com.autopulse.processor.model.TelemetryEvent;
import com.autopulse.processor.model.ValidatedTelemetryEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
public class TelemetryProcessor {
    private static final Logger log = LoggerFactory.getLogger(TelemetryProcessor.class);
    private static final int MAX_RETRIES = 3;

    private final StringRedisTemplate redisTemplate;
    private final KafkaTemplate<String, ValidatedTelemetryEvent> validatedTemplate;
    private final KafkaTemplate<String, TelemetryEvent> deadLetterTemplate;
    private final ShardRouterService shardRouterService;
    private final String validatedTopic;
    private final String deadletterTopic;
    private final Counter validatedCounter;
    private final Counter deadletterCounter;

    public TelemetryProcessor(
            StringRedisTemplate redisTemplate,
            KafkaTemplate<String, ValidatedTelemetryEvent> validatedTemplate,
            KafkaTemplate<String, TelemetryEvent> deadLetterTemplate,
            ShardRouterService shardRouterService,
            MeterRegistry meterRegistry,
            @Value("${autopulse.kafka.topics.validated}") String validatedTopic,
            @Value("${autopulse.kafka.topics.deadletter}") String deadletterTopic
    ) {
        this.redisTemplate = redisTemplate;
        this.validatedTemplate = validatedTemplate;
        this.deadLetterTemplate = deadLetterTemplate;
        this.shardRouterService = shardRouterService;
        this.validatedTopic = validatedTopic;
        this.deadletterTopic = deadletterTopic;
        this.validatedCounter = meterRegistry.counter("autopulse_processor_validated_total");
        this.deadletterCounter = meterRegistry.counter("autopulse_processor_deadletter_total");
    }

    @KafkaListener(topics = "${autopulse.kafka.topics.raw}", containerFactory = "kafkaListenerContainerFactory")
    public void onEvent(TelemetryEvent event) {
        if (event == null || event.eventId() == null || event.deviceId() == null || event.value() == null) {
            sendToDlq(event);
            return;
        }

        String idempotencyKey = "event:" + event.eventId();
        Boolean firstSeen = redisTemplate.opsForValue().setIfAbsent(idempotencyKey, "1", Duration.ofHours(24));
        if (Boolean.FALSE.equals(firstSeen)) {
            return;
        }

        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                String shard = shardRouterService.shardFor(event.tenantId(), event.deviceId(), event.region());
                ValidatedTelemetryEvent validated = new ValidatedTelemetryEvent(
                        event.eventId(),
                        event.tenantId(),
                        event.deviceId(),
                        event.region(),
                        event.metric(),
                        normalizeValue(event.value()),
                        event.timestampMs(),
                        shard
                );
                validatedTemplate.send(validatedTopic, event.deviceId(), validated);
                validatedCounter.increment();
                return;
            } catch (Exception e) {
                log.warn("Processing attempt {} failed for event {}", attempt, event.eventId(), e);
                sleepBackoff(attempt);
            }
        }
        sendToDlq(event);
    }

    private void sendToDlq(TelemetryEvent event) {
        deadLetterTemplate.send(deadletterTopic, event == null ? "unknown" : event.deviceId(), event);
        deadletterCounter.increment();
    }

    private double normalizeValue(Double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private void sleepBackoff(int attempt) {
        try {
            Thread.sleep((long) attempt * 200L);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }
}
