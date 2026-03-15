package com.autopulse.gateway.service;

import com.autopulse.gateway.model.TelemetryEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaPublishService {
    private final KafkaTemplate<String, TelemetryEvent> kafkaTemplate;
    private final String rawTopic;
    private final Counter publishCounter;

    public KafkaPublishService(
            KafkaTemplate<String, TelemetryEvent> kafkaTemplate,
            @Value("${autopulse.kafka.topics.raw}") String rawTopic,
            MeterRegistry meterRegistry
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.rawTopic = rawTopic;
        this.publishCounter = meterRegistry.counter("autopulse_gateway_published_total");
    }

    public void publish(TelemetryEvent event) {
        kafkaTemplate.send(rawTopic, event.deviceId(), event);
        publishCounter.increment();
    }
}
